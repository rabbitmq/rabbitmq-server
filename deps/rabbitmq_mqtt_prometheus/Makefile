PROJECT = rabbitmq_mqtt_prometheus
PROJECT_DESCRIPTION = Exposes rabbitmq_mqtt metrics to Prometheus
PROJECT_MOD = rabbit_mqtt_prometheus_app

define PROJECT_APP_EXTRA_KEYS
	{broker_version_requirements, []}
endef

BUILD_WITHOUT_QUIC=1
export BUILD_WITHOUT_QUIC

DEPS = rabbit_common rabbit rabbitmq_mqtt rabbitmq_prometheus
TEST_DEPS = rabbitmq_ct_helpers rabbitmq_ct_client_helpers emqtt

dep_emqtt = git https://github.com/emqx/emqtt.git 1.16.1

CT_HOOKS = rabbit_ct_hook
DEP_EARLY_PLUGINS = rabbit_common/mk/rabbitmq-early-plugin.mk
DEP_PLUGINS = rabbit_common/mk/rabbitmq-plugin.mk

include ../../rabbitmq-components.mk
include ../../erlang.mk
