defmodule ReqLLM.StreamServer.ResponseActivityTest do
  use ExUnit.Case, async: true
  import ReqLLM.Test.StreamServerHelpers
  alias ReqLLM.StreamServer

  setup do
    Process.flag(:trap_exit, true)
    :ok
  end

  test "HTTP rejection reports no response activity without consuming the stream" do
    server = start_server()
    _task = mock_http_task(server)
    :ok = StreamServer.http_event(server, {:status, 429})

    :ok =
      StreamServer.http_event(server, {:data, ~s({"error":{"message":"synthetic rejection"}})})

    assert {:ok, %{response_activity?: false, error: _}} =
             StreamServer.await_metadata(server, 1_000)

    StreamServer.cancel(server)
  end

  test "decoded response activity survives an error even when its chunks are unconsumed" do
    server = start_server()
    _task = mock_http_task(server)
    :ok = StreamServer.http_event(server, {:status, 200})

    :ok =
      StreamServer.http_event(
        server,
        {:data, "data: {\"choices\":[{\"delta\":{\"content\":\"accepted\"}}]}\n\n"}
      )

    :ok = StreamServer.http_event(server, {:error, :synthetic_transport_error})

    assert {:ok, %{response_activity?: true, error: _}} =
             StreamServer.await_metadata(server, 1_000)

    StreamServer.cancel(server)
  end

  test "a pure native protocol error marker is not response activity" do
    model = ReqLLM.model!("openai:gpt-4o-mini")
    server = start_server(provider_mod: ReqLLM.Providers.OpenAI, model: model)
    _task = mock_http_task(server)
    :ok = StreamServer.http_event(server, {:status, 200})

    body =
      "event: error\ndata: {\"type\":\"error\",\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"synthetic rejection\"}}\n\n"

    :ok = StreamServer.http_event(server, {:data, body})
    :ok = StreamServer.http_event(server, :done)

    assert {:ok, %{response_activity?: false, error_code: "rate_limit_exceeded"}} =
             StreamServer.await_metadata(server, 1_000)

    StreamServer.cancel(server)
  end

  test "an accepted protocol event counts even when the provider emits no public chunk" do
    model = ReqLLM.model!("openai:gpt-4o-mini")
    server = start_server(provider_mod: ReqLLM.Providers.OpenAI, model: model)
    _task = mock_http_task(server)
    :ok = StreamServer.http_event(server, {:status, 200})

    body =
      "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"accepted\",\"output\":[]}}\n\nevent: error\ndata: {\"type\":\"error\",\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"synthetic rejection\"}}\n\n"

    :ok = StreamServer.http_event(server, {:data, body})
    :ok = StreamServer.http_event(server, :done)

    assert {:ok, %{response_activity?: true, error_code: "rate_limit_exceeded"}} =
             StreamServer.await_metadata(server, 1_000)

    StreamServer.cancel(server)
  end
end
