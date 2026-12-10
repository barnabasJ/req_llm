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
end
