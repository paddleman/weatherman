defmodule Weatherman.Application do
  # See https://hexdocs.pm/elixir/Application.html
  # for more information on OTP Applications
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      # Registry for dynamic process naming
      {Registry, keys: :unique, name: Weatherman.Registry},
      # Dynamic supervisor for download sessions
      {DynamicSupervisor, strategy: :one_for_one, name: Weatherman.SessionsDynamicSupervisor}
    ]

    # See https://hexdocs.pm/elixir/Supervisor.html
    # for other strategies and supported options
    opts = [strategy: :one_for_one, name: Weatherman.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
