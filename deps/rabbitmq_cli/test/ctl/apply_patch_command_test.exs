## This Source Code Form is subject to the terms of the Mozilla Public
## License, v. 2.0. If a copy of the MPL was not distributed with this
## file, You can obtain one at https://mozilla.org/MPL/2.0/.
##
## Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries.  All rights reserved.

defmodule ApplyPatchCommandTest do
  use ExUnit.Case, async: false

  @command RabbitMQ.CLI.Ctl.Commands.ApplyPatchCommand

  setup_all do
    RabbitMQ.CLI.Core.Distribution.start()
    :ok
  end

  test "validate: one archive path succeeds" do
    assert @command.validate(["/tmp/app.zip"], %{}) == :ok
  end

  test "validate: no arguments fails" do
    assert @command.validate([], %{}) == {:validation_failure, :not_enough_args}
  end

  test "validate: a blank path fails" do
    assert @command.validate([""], %{}) ==
             {:validation_failure, "Archive path must not be blank"}
  end

  test "validate: extra arguments fail" do
    assert @command.validate(["/tmp/app.zip", "extra"], %{}) ==
             {:validation_failure, :too_many_args}
  end

  test "run: request to a non-existent node returns a badrpc" do
    opts = %{node: :jake@thedog, timeout: 200}
    assert match?({:badrpc, _}, @command.run(["/tmp/app.zip"], opts))
  end

  test "output: restart_emulator is success" do
    assert @command.output(:restart_emulator, %{}) == {:ok, :restart_emulator}
  end

  test "banner", _context do
    assert @command.banner(["/tmp/app.zip"], %{node: :rabbit@localhost}) ==
             "Applying patch archive \"/tmp/app.zip\" on node rabbit@localhost ..."
  end

  test "usage: the archive path is absolute and on the target node" do
    assert @command.usage_additional() == [
             ["<archive>", "absolute path of the zip archive on the target node"]
           ]
  end

  test "description covers the result list and restart_emulator" do
    assert @command.description() ==
             "Unpacks a patch archive on the target node and hot-patches the " <>
               "application in that archive. " <>
               "On success the result is a list of modules that could not be soft-purged. " <>
               "Each element is {Module, soft_purge} or {Module, brutal_purge}. " <>
               "restart_emulator is also a successful result. " <>
               "The upgrade instructions asked for an emulator restart. " <>
               "The directory is already recorded, and the next boot uses it"
  end
end
