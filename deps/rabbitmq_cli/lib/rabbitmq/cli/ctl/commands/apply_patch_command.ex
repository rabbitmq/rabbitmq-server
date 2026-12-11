## This Source Code Form is subject to the terms of the Mozilla Public
## License, v. 2.0. If a copy of the MPL was not distributed with this
## file, You can obtain one at https://mozilla.org/MPL/2.0/.
##
## Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries.  All rights reserved.

defmodule RabbitMQ.CLI.Ctl.Commands.ApplyPatchCommand do
  alias RabbitMQ.CLI.Core.DocGuide

  @behaviour RabbitMQ.CLI.CommandBehaviour

  use RabbitMQ.CLI.Core.MergesNoDefaults
  use RabbitMQ.CLI.Core.AcceptsDefaultSwitchesAndTimeout
  use RabbitMQ.CLI.Core.RequiresRabbitAppRunning

  def validate([], _) do
    {:validation_failure, :not_enough_args}
  end

  def validate(["" | _], _) do
    {:validation_failure, "Archive path must not be blank"}
  end

  def validate([_archive], _) do
    :ok
  end

  def validate(_args, _) do
    {:validation_failure, :too_many_args}
  end

  def run([archive], %{node: node_name, timeout: timeout}) do
    :rabbit_misc.rpc_call(
      node_name,
      :rabbit_patch,
      :install,
      [String.to_charlist(archive)],
      timeout
    )
  end

  def output(:restart_emulator, opts) do
    RabbitMQ.CLI.DefaultOutput.output({:ok, :restart_emulator}, opts)
  end

  def output(result, opts) do
    RabbitMQ.CLI.DefaultOutput.output(result, opts)
  end

  def usage, do: "apply_patch <archive>"

  def usage_additional() do
    [
      ["<archive>", "absolute path of the zip archive on the target node"]
    ]
  end

  def usage_doc_guides() do
    [
      DocGuide.cli()
    ]
  end

  def help_section(), do: :operations

  def description() do
    "Unpacks a patch archive on the target node and hot-patches the " <>
      "application in that archive. " <>
      "On success the result is a list of modules that could not be soft-purged. " <>
      "Each element is {Module, soft_purge} or {Module, brutal_purge}. " <>
      "restart_emulator is also a successful result. " <>
      "The upgrade instructions asked for an emulator restart. " <>
      "The directory is already recorded, and the next boot uses it"
  end

  def banner([archive], %{node: node_name}),
    do: "Applying patch archive \"#{archive}\" on node #{node_name} ..."
end
