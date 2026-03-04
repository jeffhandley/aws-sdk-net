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

using Microsoft.Extensions.AI;
using Moq;
using System;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Amazon.BedrockRuntime;

public class BedrockRealtimeClientTests
{
    #region Extension Method Tests

    [Fact]
    [Trait("UnitTest", "BedrockRuntime")]
    public void AsIRealtimeClient_InvalidArguments_Throws()
    {
        Assert.Throws<ArgumentNullException>("runtime",
            () => AmazonBedrockRuntimeExtensions.AsIRealtimeClient(null!));
    }

    [Theory]
    [Trait("UnitTest", "BedrockRuntime")]
    [InlineData(null)]
    [InlineData("amazon.nova-sonic-v1:0")]
    public void AsIRealtimeClient_ReturnsInstance(string? modelId)
    {
        var mockRuntime = new Mock<IAmazonBedrockRuntime>();
        IRealtimeClient client = mockRuntime.Object.AsIRealtimeClient(modelId);

        Assert.NotNull(client);
        var metadata = client.GetService(typeof(ChatClientMetadata)) as ChatClientMetadata;
        Assert.NotNull(metadata);
        Assert.Equal("aws.bedrock", metadata.ProviderName);
        Assert.Equal(modelId, metadata.DefaultModelId);
    }

    #endregion

    #region GetService Tests

    [Fact]
    [Trait("UnitTest", "BedrockRuntime")]
    public void GetService_ReturnsExpectedServices()
    {
        var mockRuntime = new Mock<IAmazonBedrockRuntime>();
        using IRealtimeClient client = mockRuntime.Object.AsIRealtimeClient("model");

        // Returns underlying runtime
        Assert.Same(mockRuntime.Object, client.GetService(typeof(IAmazonBedrockRuntime)));

        // Returns self
        Assert.Same(client, client.GetService(typeof(IRealtimeClient)));

        // Returns null for unknown types
        Assert.Null(client.GetService(typeof(string)));

        // Returns null when service key is provided
        Assert.Null(client.GetService(typeof(IAmazonBedrockRuntime), "someKey"));
    }

    [Fact]
    [Trait("UnitTest", "BedrockRuntime")]
    public void GetService_NullServiceType_Throws()
    {
        var mockRuntime = new Mock<IAmazonBedrockRuntime>();
        using IRealtimeClient client = mockRuntime.Object.AsIRealtimeClient("model");

        Assert.Throws<ArgumentNullException>("serviceType", () => client.GetService(null!));
    }

    [Fact]
    [Trait("UnitTest", "BedrockRuntime")]
    public void GetService_ChatClientMetadata_ReturnsCorrectMetadata()
    {
        var mockRuntime = new Mock<IAmazonBedrockRuntime>();
        using IRealtimeClient client = mockRuntime.Object.AsIRealtimeClient("amazon.nova-sonic-v1:0");

        var metadata = client.GetService(typeof(ChatClientMetadata)) as ChatClientMetadata;

        Assert.NotNull(metadata);
        Assert.Equal("aws.bedrock", metadata.ProviderName);
        Assert.Equal("amazon.nova-sonic-v1:0", metadata.DefaultModelId);
    }

    #endregion

    #region Dispose Tests

    [Fact]
    [Trait("UnitTest", "BedrockRuntime")]
    public void Dispose_CanBeCalledMultipleTimes()
    {
        var mockRuntime = new Mock<IAmazonBedrockRuntime>();
        IRealtimeClient client = mockRuntime.Object.AsIRealtimeClient("model");
        client.Dispose();

        // Second dispose should not throw
        client.Dispose();
    }

    #endregion

    #region CreateSessionAsync Tests

    [Fact]
    [Trait("UnitTest", "BedrockRuntime")]
    public async Task CreateSessionAsync_NoModelAnywhere_Throws()
    {
        var mockRuntime = new Mock<IAmazonBedrockRuntime>();
        using IRealtimeClient client = mockRuntime.Object.AsIRealtimeClient(defaultModelId: null);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(
            () => client.CreateSessionAsync());

        Assert.Contains("No model specified", ex.Message);
        Assert.Contains("amazon.nova-sonic-v1:0", ex.Message);
    }

    [Fact]
    [Trait("UnitTest", "BedrockRuntime")]
    public async Task CreateSessionAsync_ModelFromOptions_UsesOptionsModel()
    {
        var mockRuntime = new Mock<IAmazonBedrockRuntime>();
        using IRealtimeClient client = mockRuntime.Object.AsIRealtimeClient(defaultModelId: null);

        var options = new RealtimeSessionOptions { Model = "amazon.nova-sonic-v1:0" };

        // This will try to invoke the bidirectional stream and fail because
        // the mock doesn't set up InvokeModelWithBidirectionalStreamAsync,
        // but the InvalidOperationException about missing model should NOT be thrown.
        await Assert.ThrowsAsync<NullReferenceException>(
            () => client.CreateSessionAsync(options));
    }

    [Fact]
    [Trait("UnitTest", "BedrockRuntime")]
    public async Task CreateSessionAsync_DefaultModel_UsesDefaultModel()
    {
        var mockRuntime = new Mock<IAmazonBedrockRuntime>();
        using IRealtimeClient client = mockRuntime.Object.AsIRealtimeClient("amazon.nova-sonic-v1:0");

        // Will fail at the actual stream invocation, but not at model validation
        await Assert.ThrowsAsync<NullReferenceException>(
            () => client.CreateSessionAsync());
    }

    [Fact]
    [Trait("UnitTest", "BedrockRuntime")]
    public void GetService_WithServiceKey_ReturnsNull()
    {
        var mockRuntime = new Mock<IAmazonBedrockRuntime>();
        using IRealtimeClient client = mockRuntime.Object.AsIRealtimeClient("model");

        Assert.Null(client.GetService(typeof(ChatClientMetadata), "key"));
        Assert.Null(client.GetService(typeof(IAmazonBedrockRuntime), "key"));
        Assert.Null(client.GetService(typeof(IRealtimeClient), "key"));
    }

    [Fact]
    [Trait("UnitTest", "BedrockRuntime")]
    public void Dispose_AfterDispose_GetServiceStillWorks()
    {
        var mockRuntime = new Mock<IAmazonBedrockRuntime>();
        IRealtimeClient client = mockRuntime.Object.AsIRealtimeClient("model");
        client.Dispose();
        client.Dispose();

        // GetService should still work after dispose (same pattern as OpenAI)
        Assert.Null(client.GetService(typeof(string)));
    }

    #endregion
}
