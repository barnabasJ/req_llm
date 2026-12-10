defmodule ReqLLM.Streaming.TaskStartTest do
  use ExUnit.Case, async: true

  defmodule Provider do
    def attach_in_process_stream(_model, _context, opts) do
      observer = Keyword.fetch!(opts, :observer)

      stream =
        Stream.map(["synthetic"], fn text ->
          send(observer, {:stream_context, self(), Process.get(:synthetic_stream_context)})
          ReqLLM.StreamChunk.text(text)
        end)

      {:ok, stream}
    end
  end

  defmodule Sink do
    use GenServer
    def start_link(observer), do: GenServer.start_link(__MODULE__, observer)
    def init(observer), do: {:ok, observer}

    def handle_call({:http_event, event}, _from, observer) do
      send(observer, {:native_stream_event, event})
      {:reply, :ok, observer}
    end
  end

  test "in-process transport restores context before enumerating its stream" do
    observer = self()
    context = make_ref()
    sink = start_supervised!({Sink, observer})

    {:ok, pid, nil} =
      ReqLLM.Streaming.InProcessClient.start_stream(
        Provider,
        %LLMDB.Model{provider: :synthetic, id: "local"},
        ReqLLM.Context.new(),
        [
          observer: observer,
          on_stream_task_start: fn -> Process.put(:synthetic_stream_context, context) end
        ],
        sink
      )

    assert_receive {:stream_context, ^pid, ^context}
    assert_receive {:native_stream_event, _}
    assert Process.get(:synthetic_stream_context) == nil
  end

  test "stream task hooks are ignored by buffered generation and never forwarded to Req" do
    owner = self()

    body = %{
      id: "synthetic",
      model: "gpt-4o-mini",
      status: "completed",
      output: [
        %{
          type: "message",
          role: "assistant",
          content: [%{type: "output_text", text: "hello", annotations: []}]
        }
      ],
      choices: [
        %{index: 0, message: %{role: "assistant", content: "hello"}, finish_reason: "stop"}
      ],
      usage: %{input_tokens: 1, output_tokens: 1, total_tokens: 2}
    }

    assert {:ok, response} =
             ReqLLM.generate_text("openai:gpt-4o-mini", "synthetic",
               api_key: "synthetic-hook",
               cache: nil,
               on_stream_task_start: fn -> send(owner, :stream_hook_invoked) end,
               req_http_options: [
                 plug: fn conn ->
                   {:ok, request_body, conn} = Plug.Conn.read_body(conn)
                   refute request_body =~ "on_stream_task_start"
                   Req.Test.json(conn, body)
                 end
               ]
             )

    assert ReqLLM.Response.text(response) == "hello"
    refute_received :stream_hook_invoked
  end

  test "callback runs in the transport task and has request-local captured values" do
    owner = self()
    context = make_ref()

    task =
      Task.async(fn ->
        ReqLLM.Streaming.TaskStart.run(
          on_stream_task_start: fn ->
            send(owner, {:restored, context, self()})
          end
        )
      end)

    pid = task.pid
    assert_receive {:restored, ^context, ^pid}
    Task.await(task)
    refute_receive {:restored, _, _}
  end

  test "absent callback preserves existing behavior" do
    assert :ok = ReqLLM.Streaming.TaskStart.run([])
  end
end
