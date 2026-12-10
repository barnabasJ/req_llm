defmodule ReqLLM.Streaming.TaskStart do
  @moduledoc false

  @spec run(keyword()) :: term()
  def run(opts) do
    case Keyword.get(opts, :on_stream_task_start) do
      nil -> :ok
      callback when is_function(callback, 0) -> callback.()
    end
  end
end
