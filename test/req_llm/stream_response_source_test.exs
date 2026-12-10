defmodule ReqLLM.StreamResponseSourceTest do
  use ExUnit.Case, async: true
  alias ReqLLM.{Context, StreamChunk, StreamResponse, StreamResponse.MetadataHandle}

  test "terminal source selects the actual native provider builder, model and context" do
    model = %LLMDB.Model{provider: :anthropic, id: "synthetic-fallback"}
    context = Context.new([Context.user("selected source")])

    {:ok, metadata} =
      MetadataHandle.start_link(fn ->
        %{finish_reason: :stop, response_source: %{model: model, context: context}}
      end)

    stream = %StreamResponse{
      stream: [StreamChunk.text("done")],
      metadata_handle: metadata,
      cancel: fn -> :ok end,
      model: %LLMDB.Model{provider: :openai, id: "initial"},
      context: Context.new([Context.user("initial source")])
    }

    assert {:ok, response} = StreamResponse.to_response(stream)
    assert response.model == "synthetic-fallback"
    assert Context.to_list(response.context) |> hd() == Context.user("selected source")
    assert ReqLLM.Response.text(response) == "done"
    refute Map.has_key?(response.provider_meta, :response_source)
  end

  test "a malformed terminal source fails explicitly" do
    {:ok, metadata} = MetadataHandle.start_link(fn -> %{response_source: %{model: "invalid"}} end)

    stream = %StreamResponse{
      stream: [],
      metadata_handle: metadata,
      cancel: fn -> :ok end,
      model: %LLMDB.Model{provider: :openai, id: "initial"},
      context: Context.new([])
    }

    assert {:error, %ReqLLM.Error.Invalid.Parameter{parameter: "response_source"}} =
             StreamResponse.to_response(stream)
  end
end
