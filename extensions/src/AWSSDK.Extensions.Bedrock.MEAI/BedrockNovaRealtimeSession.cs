/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * 
 * Licensed under the Apache License, Version 2.0 (the "License").
 * You may not use this file except in compliance with the License.
 * A copy of the License is located at
 * 
 *  http://aws.amazon.com/apache2.0
 * 
 * or in the "license" file accompanying this file. This file is distributed
 * on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing
 * permissions and limitations under the License.
 */

#if NET8_0_OR_GREATER

using Amazon.BedrockRuntime.Model;
using Amazon.Runtime.EventStreams;
using Microsoft.Extensions.AI;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace Amazon.BedrockRuntime;

/// <summary>
/// Provides an <see cref="IRealtimeSession"/> implementation for Amazon Bedrock's Nova Sonic model,
/// wrapping the bidirectional streaming protocol where JSON events are exchanged inside
/// <see cref="BidirectionalInputPayloadPart.Bytes"/> and <see cref="BidirectionalOutputPayloadPart.Bytes"/>.
/// </summary>
/// <remarks>
/// Nova Sonic uses a hierarchical event protocol:
///   sessionStart → promptStart → contentStart → audioInput/textInput → contentEnd → promptEnd → sessionEnd
/// Output events follow a similar pattern:
///   completionStart → contentStart → audioOutput/textOutput/toolUse → contentEnd → completionEnd
/// </remarks>
#pragma warning disable MEAI001
[Experimental("MEAI001")]
internal sealed class BedrockNovaRealtimeSession : IRealtimeSession
{
  private readonly IAmazonBedrockRuntime _runtime;
  private readonly string _modelId;
  private readonly ChatClientMetadata _metadata;

  // Session-level identifiers
  private readonly string _sessionId = Guid.NewGuid().ToString();
  private string _promptName = Guid.NewGuid().ToString();

  // Outbound channel: SendClientMessageAsync writes events, BodyPublisher reads them.
  // Using Channel instead of BlockingCollection to avoid blocking thread pool threads.
  private readonly Channel<JsonObject> _outboundChannel = Channel.CreateUnbounded<JsonObject>();
  private readonly ConcurrentQueue<RealtimeServerMessage> _inboundQueue = new();
  private readonly SemaphoreSlim _inboundSignal = new(0);

  private InvokeModelWithBidirectionalStreamResponse? _response;
  private bool _responseInProgress;
  private int _disposed;

  /// <inheritdoc />
  public RealtimeSessionOptions? Options { get; private set; }

  internal BedrockNovaRealtimeSession(
    IAmazonBedrockRuntime runtime,
    string modelId,
    RealtimeSessionOptions? options)
  {
    _runtime = runtime ?? throw new ArgumentNullException(nameof(runtime));
    _modelId = modelId;
    _metadata = new ChatClientMetadata(AmazonBedrockRuntimeExtensions.ProviderName, defaultModelId: modelId);
    Options = options;
  }

  /// <summary>Connects to Nova Sonic and sends the initial session/prompt setup events.</summary>
  internal async Task ConnectAsync(CancellationToken cancellationToken)
  {
    var request = new InvokeModelWithBidirectionalStreamRequest
    {
      ModelId = _modelId,
      BodyPublisher = PublishNextEventAsync,
    };

    // Queue the initial setup events before invoking
    EnqueueSessionStart();
    EnqueuePromptStart();
    EnqueueSystemInstruction();
    EnqueueToolConfiguration();

    _response = await _runtime.InvokeModelWithBidirectionalStreamAsync(request, cancellationToken)
      .ConfigureAwait(false);

    // Wire up the output event handler
    _response.Body.ChunkReceived += OnChunkReceived;
    _response.Body.StartProcessing();
  }

  /// <inheritdoc />
  public Task UpdateAsync(RealtimeSessionOptions options, CancellationToken cancellationToken = default)
  {
    // Nova Sonic configures the session at connection time via sessionStart/promptStart events.
    // Mid-session reconfiguration is not supported by the protocol.
    Options = options ?? throw new ArgumentNullException(nameof(options));
    return Task.CompletedTask;
  }

  /// <inheritdoc />
  public async Task SendClientMessageAsync(
    RealtimeClientMessage message,
    CancellationToken cancellationToken = default)
  {
    if (message == null) throw new ArgumentNullException(nameof(message));
    cancellationToken.ThrowIfCancellationRequested();

    switch (message)
    {
      case RealtimeClientInputAudioBufferAppendMessage audioAppend:
        HandleAudioAppend(audioAppend);
        break;

      case RealtimeClientInputAudioBufferCommitMessage:
        HandleAudioCommit();
        break;

      case RealtimeClientConversationItemCreateMessage itemCreate:
        HandleConversationItemCreate(itemCreate);
        break;

      case RealtimeClientResponseCreateMessage:
        // Nova Sonic generates responses automatically after contentEnd.
        // Sending contentEnd triggers the response.
        break;
    }
  }

  /// <inheritdoc />
  public async IAsyncEnumerable<RealtimeServerMessage> GetStreamingResponseAsync(
    [EnumeratorCancellation] CancellationToken cancellationToken = default)
  {
    while (!cancellationToken.IsCancellationRequested)
    {
      // Wait for an inbound message
      try
      {
        await _inboundSignal.WaitAsync(cancellationToken).ConfigureAwait(false);
      }
      catch (OperationCanceledException)
      {
        yield break;
      }

      while (_inboundQueue.TryDequeue(out var msg))
      {
        yield return msg;
      }
    }
  }

  /// <inheritdoc />
  public object? GetService(Type serviceType, object? serviceKey = null)
  {
    if (serviceType == null) throw new ArgumentNullException(nameof(serviceType));
    if (serviceKey is not null) return null;

    if (serviceType == typeof(ChatClientMetadata)) return _metadata;
    if (serviceType.IsInstanceOfType(this)) return this;

    return null;
  }

  /// <inheritdoc />
  public void Dispose()
  {
    if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

    try
    {
      EnqueueSessionEnd();
      _outboundChannel.Writer.TryComplete();
    }
    catch (ChannelClosedException) { }

    _response?.Dispose();
    _inboundSignal.Dispose();
  }

  /// <inheritdoc />
  public ValueTask DisposeAsync()
  {
    Dispose();
    return default;
  }

  #region BodyPublisher (pulls events from the outbound queue)

  /// <summary>
  /// Pull-based publisher called by the AWS SDK to get the next outbound event.
  /// Returns null to signal stream completion. Uses Channel for async-friendly waiting
  /// instead of BlockingCollection to avoid blocking thread pool threads.
  /// Writes JSON directly as UTF-8 to avoid an intermediate string allocation.
  /// </summary>
  private async Task<IInvokeModelWithBidirectionalStreamInputEvent> PublishNextEventAsync()
  {
    try
    {
      var jsonEvent = await _outboundChannel.Reader.ReadAsync().ConfigureAwait(false);

      var ms = new MemoryStream();
      using (var writer = new System.Text.Json.Utf8JsonWriter(ms))
      {
        jsonEvent.WriteTo(writer);
      }
      ms.Position = 0;

      return new BidirectionalInputPayloadPart { Bytes = ms };
    }
    catch (ChannelClosedException) { }
    catch (OperationCanceledException) { }

    // null signals stream completion (SDK documentation convention; typed as non-nullable)
    return null!;
  }

  #endregion

  #region Output Event Handler

  private void OnChunkReceived(object? sender, Amazon.Runtime.EventStreams.EventStreamEventReceivedArgs<BidirectionalOutputPayloadPart> args)
  {
    var payload = args.EventStreamEvent;
    if (payload?.Bytes == null) return;

    try
    {
      var json = JsonNode.Parse(payload.Bytes);
      if (json is not JsonObject obj) return;

      var eventType = obj["eventType"]?.GetValue<string>();
      if (eventType == null) return;

      foreach (var mapped in MapOutputEvent(eventType, obj))
      {
        _inboundQueue.Enqueue(mapped);
        _inboundSignal.Release();
      }
    }
    catch (JsonException)
    {
      // Malformed JSON in output event payload — skip
    }
  }

  /// <summary>
  /// Maps Nova Sonic output events to MEAI message types. Uses raw <see cref="JsonObject"/>
  /// because the AWS SDK does not provide strongly-typed classes for the Nova Sonic event protocol;
  /// the bidirectional stream exchanges JSON payloads inside <see cref="BidirectionalOutputPayloadPart.Bytes"/>.
  /// </summary>
  private IEnumerable<RealtimeServerMessage> MapOutputEvent(string eventType, JsonObject obj)
  {
    switch (eventType)
    {
      case "completionStart":
        if (!_responseInProgress)
        {
          _responseInProgress = true;
          yield return new RealtimeServerResponseCreatedMessage(RealtimeServerMessageType.ResponseCreated)
          {
            RawRepresentation = obj,
          };
        }
        break;

      case "contentStart":
        // contentStart for TOOL role indicates a tool call is beginning
        var role = obj["role"]?.GetValue<string>();
        if (string.Equals(role, "TOOL", StringComparison.OrdinalIgnoreCase))
        {
          // Tool use content start — the actual tool details come in a toolUse event
        }
        break;

      case "textOutput":
        var text = obj["text"]?.GetValue<string>();
        if (!string.IsNullOrEmpty(text))
        {
          yield return new RealtimeServerOutputTextAudioMessage(RealtimeServerMessageType.OutputTextDelta)
          {
            Text = text,
            RawRepresentation = obj,
          };
        }
        break;

      case "audioOutput":
        var audioBase64 = obj["audioChunk"]?.GetValue<string>();
        if (!string.IsNullOrEmpty(audioBase64))
        {
          yield return new RealtimeServerOutputTextAudioMessage(RealtimeServerMessageType.OutputAudioDelta)
          {
            Audio = audioBase64,
            RawRepresentation = obj,
          };
        }
        break;

      case "toolUse":
        var toolName = obj["toolName"]?.GetValue<string>() ?? string.Empty;
        var toolUseId = obj["toolUseId"]?.GetValue<string>() ?? obj["contentName"]?.GetValue<string>() ?? string.Empty;
        Dictionary<string, object?>? args = null;

        var paramsNode = obj["parameters"];
        if (paramsNode is JsonObject paramsObj)
        {
          args = new Dictionary<string, object?>();
          foreach (var kvp in paramsObj)
          {
            args[kvp.Key] = kvp.Value?.ToString();
          }
        }

        var contents = new List<AIContent>
        {
          new FunctionCallContent(toolUseId, toolName, args)
        };
        var item = new RealtimeContentItem(contents, id: toolUseId, role: ChatRole.Assistant);

        yield return new RealtimeServerResponseOutputItemMessage(RealtimeServerMessageType.ResponseOutputItemAdded)
        {
          Item = item,
          RawRepresentation = obj,
        };
        yield return new RealtimeServerResponseOutputItemMessage(RealtimeServerMessageType.ResponseOutputItemDone)
        {
          Item = item,
          RawRepresentation = obj,
        };
        break;

      case "contentEnd":
        // Individual content block complete
        var stopReason = obj["stopReason"]?.GetValue<string>();
        if (string.Equals(stopReason, "TOOL_USE", StringComparison.OrdinalIgnoreCase))
        {
          // Tool use content ended — FunctionInvocation middleware will handle
        }
        break;

      case "completionEnd":
        _responseInProgress = false;
        var usage = ParseUsage(obj);
        yield return new RealtimeServerResponseCreatedMessage(RealtimeServerMessageType.ResponseDone)
        {
          Usage = usage,
          RawRepresentation = obj,
        };
        break;

      case "inputTranscript":
        var inputText = obj["text"]?.GetValue<string>();
        if (inputText != null)
        {
          yield return new RealtimeServerInputAudioTranscriptionMessage(
            RealtimeServerMessageType.InputAudioTranscriptionCompleted)
          {
            Transcription = inputText,
            RawRepresentation = obj,
          };
        }
        break;

      case "outputTranscript":
        var outputText = obj["text"]?.GetValue<string>();
        if (outputText != null)
        {
          yield return new RealtimeServerOutputTextAudioMessage(
            RealtimeServerMessageType.OutputAudioTranscriptionDelta)
          {
            Text = outputText,
            RawRepresentation = obj,
          };
        }
        break;

      case "error":
        var errorMsg = obj["message"]?.GetValue<string>() ?? "Unknown error";
        yield return new RealtimeServerErrorMessage
        {
          Error = new ErrorContent(errorMsg),
          RawRepresentation = obj,
        };
        break;

      default:
        // Pass through unknown events as raw content
        yield return new RealtimeServerMessage
        {
          Type = RealtimeServerMessageType.RawContentOnly,
          RawRepresentation = obj,
        };
        break;
    }
  }

  private static UsageDetails? ParseUsage(JsonObject obj)
  {
    var usageNode = obj["usage"];
    if (usageNode is not JsonObject usage) return null;

    int inputTokens = usage["inputTokens"]?.GetValue<int>() ?? 0;
    int outputTokens = usage["outputTokens"]?.GetValue<int>() ?? 0;

    return new UsageDetails
    {
      InputTokenCount = inputTokens,
      OutputTokenCount = outputTokens,
      TotalTokenCount = inputTokens + outputTokens,
    };
  }

  #endregion

  #region Send Helpers (MEAI → Nova Sonic JSON events)

  private void HandleAudioAppend(RealtimeClientInputAudioBufferAppendMessage audioAppend)
  {
    if (audioAppend.Content is null || !audioAppend.Content.HasTopLevelMediaType("audio"))
      return;

    byte[] audioBytes = ExtractAudioBytes(audioAppend.Content);
    string base64 = Convert.ToBase64String(audioBytes);

    var audioContentName = Guid.NewGuid().ToString();

    // contentStart for audio
    Enqueue(new JsonObject
    {
      ["eventType"] = "contentStart",
      ["sessionId"] = _sessionId,
      ["promptName"] = _promptName,
      ["contentName"] = audioContentName,
      ["role"] = "USER",
      ["mediaType"] = "audio/lpcm",
    });

    // audioInput chunk
    Enqueue(new JsonObject
    {
      ["eventType"] = "audioInput",
      ["sessionId"] = _sessionId,
      ["promptName"] = _promptName,
      ["contentName"] = audioContentName,
      ["audioChunk"] = base64,
    });

    // contentEnd
    Enqueue(new JsonObject
    {
      ["eventType"] = "contentEnd",
      ["sessionId"] = _sessionId,
      ["promptName"] = _promptName,
      ["contentName"] = audioContentName,
    });
  }

  private void HandleAudioCommit()
  {
    // Nova Sonic uses VAD and contentEnd to signal end of audio input.
    // An explicit commit can be represented as a promptEnd + new promptStart cycle.
    // For simplicity, we rely on the contentEnd sent in HandleAudioAppend.
  }

  private void HandleConversationItemCreate(RealtimeClientConversationItemCreateMessage itemCreate)
  {
    if (itemCreate.Item?.Contents is null or { Count: 0 }) return;

    var firstContent = itemCreate.Item.Contents[0];

    // Function result
    if (firstContent is FunctionResultContent functionResult)
    {
      var contentName = Guid.NewGuid().ToString();

      Enqueue(new JsonObject
      {
        ["eventType"] = "contentStart",
        ["sessionId"] = _sessionId,
        ["promptName"] = _promptName,
        ["contentName"] = contentName,
        ["role"] = "TOOL",
        ["mediaType"] = "application/json",
      });

      Enqueue(new JsonObject
      {
        ["eventType"] = "toolResult",
        ["sessionId"] = _sessionId,
        ["promptName"] = _promptName,
        ["contentName"] = contentName,
        ["toolUseId"] = functionResult.CallId ?? string.Empty,
        ["data"] = JsonNode.Parse(
          functionResult.Result?.ToString() ?? "{}") ?? new JsonObject(),
      });

      Enqueue(new JsonObject
      {
        ["eventType"] = "contentEnd",
        ["sessionId"] = _sessionId,
        ["promptName"] = _promptName,
        ["contentName"] = contentName,
      });

      return;
    }

    // Text input
    foreach (var content in itemCreate.Item.Contents)
    {
      if (content is TextContent textContent && !string.IsNullOrEmpty(textContent.Text))
      {
        var contentName = Guid.NewGuid().ToString();

        Enqueue(new JsonObject
        {
          ["eventType"] = "contentStart",
          ["sessionId"] = _sessionId,
          ["promptName"] = _promptName,
          ["contentName"] = contentName,
          ["role"] = "USER",
          ["mediaType"] = "text/plain",
        });

        Enqueue(new JsonObject
        {
          ["eventType"] = "textInput",
          ["sessionId"] = _sessionId,
          ["promptName"] = _promptName,
          ["contentName"] = contentName,
          ["text"] = textContent.Text,
        });

        Enqueue(new JsonObject
        {
          ["eventType"] = "contentEnd",
          ["sessionId"] = _sessionId,
          ["promptName"] = _promptName,
          ["contentName"] = contentName,
        });
      }
    }
  }

  private static byte[] ExtractAudioBytes(DataContent content)
  {
    string? dataUri = content.Uri?.ToString();

    if (dataUri is not null)
    {
      int commaIndex = dataUri.LastIndexOf(',');
      if (commaIndex >= 0 && commaIndex < dataUri.Length - 1)
      {
        string base64 = dataUri.Substring(commaIndex + 1);
        return Convert.FromBase64String(base64);
      }
    }

    return content.Data.ToArray();
  }

  #endregion

  #region Nova Sonic Session Setup Events

  private void EnqueueSessionStart()
  {
    var inferenceConfig = new JsonObject();

    if (Options?.MaxOutputTokens is int maxTokens)
    {
      inferenceConfig["maxTokens"] = maxTokens;
    }

    Enqueue(new JsonObject
    {
      ["eventType"] = "sessionStart",
      ["sessionId"] = _sessionId,
      ["inferenceConfig"] = inferenceConfig,
    });
  }

  private void EnqueuePromptStart()
  {
    var audioConfig = new JsonObject
    {
      ["mediaType"] = "audio/lpcm",
      ["sampleRateHertz"] = 24000,
      ["encoding"] = "base64",
    };

    // Voice
    if (!string.IsNullOrEmpty(Options?.Voice))
    {
      audioConfig["voiceId"] = Options!.Voice;
    }

    Enqueue(new JsonObject
    {
      ["eventType"] = "promptStart",
      ["sessionId"] = _sessionId,
      ["promptName"] = _promptName,
      ["audioOutputConfig"] = audioConfig,
    });
  }

  private void EnqueueSystemInstruction()
  {
    if (string.IsNullOrEmpty(Options?.Instructions)) return;

    var contentName = Guid.NewGuid().ToString();

    Enqueue(new JsonObject
    {
      ["eventType"] = "contentStart",
      ["sessionId"] = _sessionId,
      ["promptName"] = _promptName,
      ["contentName"] = contentName,
      ["role"] = "SYSTEM",
      ["mediaType"] = "text/plain",
    });

    Enqueue(new JsonObject
    {
      ["eventType"] = "textInput",
      ["sessionId"] = _sessionId,
      ["promptName"] = _promptName,
      ["contentName"] = contentName,
      ["text"] = Options!.Instructions,
    });

    Enqueue(new JsonObject
    {
      ["eventType"] = "contentEnd",
      ["sessionId"] = _sessionId,
      ["promptName"] = _promptName,
      ["contentName"] = contentName,
    });
  }

  private void EnqueueToolConfiguration()
  {
    if (Options?.Tools is not { Count: > 0 }) return;

    var tools = new JsonArray();
    foreach (var tool in Options.Tools)
    {
      if (tool is AIFunction aiFunction)
      {
        var toolDef = new JsonObject
        {
          ["toolName"] = aiFunction.Name,
          ["description"] = aiFunction.Description,
        };

        if (aiFunction.JsonSchema is JsonElement schemaElement)
        {
          toolDef["parameters"] = JsonNode.Parse(schemaElement.GetRawText());
        }

        tools.Add((JsonNode)toolDef);
      }
    }

    if (tools.Count > 0)
    {
      Enqueue(new JsonObject
      {
        ["eventType"] = "toolConfig",
        ["sessionId"] = _sessionId,
        ["promptName"] = _promptName,
        ["tools"] = tools,
      });
    }
  }

  private void EnqueueSessionEnd()
  {
    // promptEnd
    Enqueue(new JsonObject
    {
      ["eventType"] = "promptEnd",
      ["sessionId"] = _sessionId,
      ["promptName"] = _promptName,
    });

    // sessionEnd
    Enqueue(new JsonObject
    {
      ["eventType"] = "sessionEnd",
      ["sessionId"] = _sessionId,
    });
  }

  private void Enqueue(JsonObject evt)
  {
    _outboundChannel.Writer.TryWrite(evt);
  }

  #endregion
}
#pragma warning restore MEAI001

#endif // NET8_0_OR_GREATER
