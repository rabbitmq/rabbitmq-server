#!/usr/bin/env bash

SCRIPT="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

TEST_CASES_PATH=/queuesAndStreams
TEST_CONFIG_PATH=/basic-auth
PROFILES="disable-stream-management mqtt-qos0-registry-disabled"

source $SCRIPT/../../bin/suite_template $@
run
