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
using Microsoft.Extensions.AI;
using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;

namespace Amazon.BedrockRuntime;

/// <summary>
/// Provides an <see cref="IRealtimeClient"/> implementation for Amazon Bedrock's Nova Sonic model
/// using the <see cref="IAmazonBedrockRuntime.InvokeModelWithBidirectionalStreamAsync"/> API.
/// </summary>
#pragma warning disable MEAI001
[Experimental("MEAI001")]
internal sealed class BedrockNovaRealtimeClient : IRealtimeClient
{
  private readonly IAmazonBedrockRuntime _runtime;
  private readonly string? _defaultModelId;
  private readonly ChatClientMetadata _metadata;

  /// <summary>Initializes a new instance of <see cref="BedrockNovaRealtimeClient"/>.</summary>
  internal BedrockNovaRealtimeClient(IAmazonBedrockRuntime runtime, string? defaultModelId)
  {
    _runtime = runtime ?? throw new ArgumentNullException(nameof(runtime));
    _defaultModelId = defaultModelId;
    _metadata = new ChatClientMetadata(AmazonBedrockRuntimeExtensions.ProviderName, defaultModelId: defaultModelId);
  }

  /// <inheritdoc />
  public async Task<IRealtimeClientSession> CreateSessionAsync(
    RealtimeSessionOptions? options = null,
    CancellationToken cancellationToken = default)
  {
    string modelId = options?.Model ?? _defaultModelId
      ?? throw new InvalidOperationException(
        "No model specified. Provide a model via RealtimeSessionOptions.Model " +
        "or the defaultModelId constructor parameter. Nova Sonic model ID: amazon.nova-sonic-v1:0");

    var session = new BedrockNovaRealtimeSession(_runtime, modelId, options);
    await session.ConnectAsync(cancellationToken).ConfigureAwait(false);
    return session;
  }

  /// <inheritdoc />
  public object? GetService(Type serviceType, object? serviceKey = null)
  {
    if (serviceType == null) throw new ArgumentNullException(nameof(serviceType));
    if (serviceKey is not null) return null;

    if (serviceType == typeof(ChatClientMetadata)) return _metadata;
    if (serviceType.IsInstanceOfType(this)) return this;
    if (serviceType.IsInstanceOfType(_runtime)) return _runtime;

    return null;
  }

  /// <inheritdoc />
  public void Dispose()
  {
    // Runtime lifecycle is not owned by this wrapper.
  }
}
#pragma warning restore MEAI001

#endif // NET8_0_OR_GREATER
