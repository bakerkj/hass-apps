# Changelog

## [0.1.31](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.30...container_info_mqtt-v0.1.31) (2026-12-31)


### Miscellaneous Chores

* **base:** bring addons green on HA base 3.25 ([#718](https://github.com/bakerkj/hass-apps/issues/718)) ([5f57931](https://github.com/bakerkj/hass-apps/commit/5f5793135cb253cea047d077905a9cc79a5aba5c))

## [0.1.30](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.29...container_info_mqtt-v0.1.30) (2026-12-19)


### Miscellaneous Chores

* **deps:** apk wave bump (python3=3.14.11-r0, nginx, ffmpeg, docker-cli, ...) without .python-version ([#684](https://github.com/bakerkj/hass-apps/issues/684)) ([20dcea5](https://github.com/bakerkj/hass-apps/commit/20dcea5b175c46fbe30a8d03d22e48e0c8c60779))
* **deps:** combined apk bump — python3 3.14.10-r1 + curl 8.23.0-r0 ([#614](https://github.com/bakerkj/hass-apps/issues/614)) ([19198ca](https://github.com/bakerkj/hass-apps/commit/19198caafa73aefa62b681751ce6b3c29a883f46))
* **deps:** update alpine apk packages ([#589](https://github.com/bakerkj/hass-apps/issues/589)) ([06f2736](https://github.com/bakerkj/hass-apps/commit/06f2736b513f20a146783b8d8fb4a13b2bfff52c))
* **deps:** update alpine apk packages ([#639](https://github.com/bakerkj/hass-apps/issues/639)) ([89edde4](https://github.com/bakerkj/hass-apps/commit/89edde4ac43864b61eed176c16d6185937aa3238))
* **deps:** update dependency docker-cli to v29.9.3-r0 ([#629](https://github.com/bakerkj/hass-apps/issues/629)) ([9566bec](https://github.com/bakerkj/hass-apps/commit/9566becb23fd7eae9224cabf26c5822e02e04ca5))
* **deps:** update dependency python3 to v3.14.10-r2 ([#658](https://github.com/bakerkj/hass-apps/issues/658)) ([d25e12f](https://github.com/bakerkj/hass-apps/commit/d25e12ffeb51e8830a1eca3c787e19de6353b63f))

## [0.1.29](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.28...container_info_mqtt-v0.1.29) (2026-10-19)


### Miscellaneous Chores

* **deps:** update alpine apk packages ([#544](https://github.com/bakerkj/hass-apps/issues/544)) ([130ecf0](https://github.com/bakerkj/hass-apps/commit/130ecf06be12e5b15a9efcc6c65bf73763b22ca7))
* **deps:** update alpine apk packages ([#579](https://github.com/bakerkj/hass-apps/issues/579)) ([c4d06e3](https://github.com/bakerkj/hass-apps/commit/c4d06e38490b58da66bd858344e94da6619eb8e1))

## [0.1.28](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.27...container_info_mqtt-v0.1.28) (2026-09-06)


### Miscellaneous Chores

* **deps:** update alpine apk packages ([#497](https://github.com/bakerkj/hass-apps/issues/497)) ([0c1ae23](https://github.com/bakerkj/hass-apps/commit/0c1ae231c08ce372f78aa3e656fd912274a99105))

## [0.1.27](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.26...container_info_mqtt-v0.1.27) (2026-08-24)


### Bug Fixes

* **container_info_mqtt:** clear discovery for containers removed between reconnects ([#479](https://github.com/bakerkj/hass-apps/issues/479)) ([d26ac56](https://github.com/bakerkj/hass-apps/commit/d26ac564e31ee8f5282bda3beaf426235d8cbd67))


### Miscellaneous Chores

* **deps:** update dependency python3 to v3.14.7-r0 ([#451](https://github.com/bakerkj/hass-apps/issues/451)) ([dccea21](https://github.com/bakerkj/hass-apps/commit/dccea21b978d96bc394dc60e21f3ff6c48116636))
* **deps:** update dependency python3 to v3.14.7-r1 ([#468](https://github.com/bakerkj/hass-apps/issues/468)) ([0eaea96](https://github.com/bakerkj/hass-apps/commit/0eaea9631fbc1facb14fb451e9efc7effdd2ec9f))

## [0.1.26](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.25...container_info_mqtt-v0.1.26) (2026-08-08)


### Bug Fixes

* never join paho's network thread on any shutdown path ([#444](https://github.com/bakerkj/hass-apps/issues/444)) ([bdc2c02](https://github.com/bakerkj/hass-apps/commit/bdc2c025aa644eb37f79f346130ba0e148546f23))

## [0.1.25](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.24...container_info_mqtt-v0.1.25) (2026-07-31)


### Bug Fixes

* **container_info_mqtt:** guard prune_stale_discovery against slug-convention drift ([#386](https://github.com/bakerkj/hass-apps/issues/386)) ([8a1e572](https://github.com/bakerkj/hass-apps/commit/8a1e5720729868ae1989ff9f444342404314c8d7))
* **container_info_mqtt:** strip app_ prefix like addon_ in display name ([#383](https://github.com/bakerkj/hass-apps/issues/383)) ([605e9d1](https://github.com/bakerkj/hass-apps/commit/605e9d163bee1631554cda9ba275586d07368fae))

## [0.1.24](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.23...container_info_mqtt-v0.1.24) (2026-07-24)


### Miscellaneous Chores

* add per-addon .dockerignore and ship LICENSE in each image ([#302](https://github.com/bakerkj/hass-apps/issues/302)) ([b74f977](https://github.com/bakerkj/hass-apps/commit/b74f977af0ac684e864a88d9fdf64d5f62cef853))
* **deps:** update pre-commit hook astral-sh/ruff-pre-commit to v0.16.0 ([#331](https://github.com/bakerkj/hass-apps/issues/331)) ([6cc91f4](https://github.com/bakerkj/hass-apps/commit/6cc91f47b7c17f2b428b41288c403a9a1a3cdac5))
* harden shellcheck config and fix uncovered findings ([#310](https://github.com/bakerkj/hass-apps/issues/310)) ([868e4f2](https://github.com/bakerkj/hass-apps/commit/868e4f26a6a9bbb1d54fdb67e1d187ccec22bc8f))

## [0.1.23](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.22...container_info_mqtt-v0.1.23) (2026-06-20)


### Miscellaneous Chores

* **3.14:** drop redundant from __future__ import annotations ([#253](https://github.com/bakerkj/hass-apps/issues/253)) ([4eba832](https://github.com/bakerkj/hass-apps/commit/4eba832ce9136f7e1afc3b9ec9ecd975714eb60c))
* **deps:** update alpine apk packages to v29.5.2-r0 ([#195](https://github.com/bakerkj/hass-apps/issues/195)) ([e685982](https://github.com/bakerkj/hass-apps/commit/e6859825824e3103291ee853b6abc1d6faafdd27))
* **deps:** update dependency docker-cli to v29.5.1-r0 ([#184](https://github.com/bakerkj/hass-apps/issues/184)) ([0e022d1](https://github.com/bakerkj/hass-apps/commit/0e022d1c2d84efff0aef4ee65d5f0aa3cb75ebf2))
* **deps:** update home-assistant base images to v3.24 ([#237](https://github.com/bakerkj/hass-apps/issues/237)) ([a9bf453](https://github.com/bakerkj/hass-apps/commit/a9bf4535753e15c7713530b20fbe836725184838))


### Code Refactoring

* per-addon test layout ([#239](https://github.com/bakerkj/hass-apps/issues/239)) ([bc5b93b](https://github.com/bakerkj/hass-apps/commit/bc5b93b60f31901d14f3bd0393289946e1eec1f2))

## [0.1.22](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.21...container_info_mqtt-v0.1.22) (2026-05-18)


### Bug Fixes

* **container_info_mqtt:** reconcile retained discovery for active containers ([#178](https://github.com/bakerkj/hass-apps/issues/178)) ([aac5aba](https://github.com/bakerkj/hass-apps/commit/aac5aba68853495e9103a2a6428eaea5aec544c9))

## [0.1.21](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.20...container_info_mqtt-v0.1.21) (2026-05-17)


### Miscellaneous Chores

* **deps:** update alpine apk packages ([#176](https://github.com/bakerkj/hass-apps/issues/176)) ([92ab256](https://github.com/bakerkj/hass-apps/commit/92ab2568f56b3367b87da9f2d6ca39659c69737c))

## [0.1.20](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.19...container_info_mqtt-v0.1.20) (2026-05-17)


### Features

* **container_info_mqtt:** report container start time instead of uptime ([#174](https://github.com/bakerkj/hass-apps/issues/174)) ([3bdbcca](https://github.com/bakerkj/hass-apps/commit/3bdbcca35a3801c04677057318c0c6b21d86024a))


### Bug Fixes

* **container_info_mqtt:** coarsen metric rounding to cut recorder churn ([#175](https://github.com/bakerkj/hass-apps/issues/175)) ([d1fbd81](https://github.com/bakerkj/hass-apps/commit/d1fbd8121d42a4c750b02b3f3a80fcb6399c59a9))


### Documentation

* **container_info_mqtt:** add config screen labels and descriptions ([#163](https://github.com/bakerkj/hass-apps/issues/163)) ([1bc9ba4](https://github.com/bakerkj/hass-apps/commit/1bc9ba44c7321c5569f5145fe39ce44f2ea8f82b))

## [0.1.19](https://github.com/bakerkj/hass-apps/compare/container_info_mqtt-v0.1.18...container_info_mqtt-v0.1.19) (2026-05-15)


### Features

* publish prebuilt images to GHCR for remaining addons ([#153](https://github.com/bakerkj/hass-apps/issues/153)) ([3dc7225](https://github.com/bakerkj/hass-apps/commit/3dc72252e951af7690ad423d1e41e5c38b3ff242))


### Build System

* use buildkit apk cache mount in addon Dockerfiles ([#149](https://github.com/bakerkj/hass-apps/issues/149)) ([4ffdd60](https://github.com/bakerkj/hass-apps/commit/4ffdd60e064b49de1050eb617604edf04d3cc3f9))


### Continuous Integration

* adopt release-please for monorepo release automation ([#130](https://github.com/bakerkj/hass-apps/issues/130)) ([873c018](https://github.com/bakerkj/hass-apps/commit/873c018662fc5f0b667f11c255ab80c3d1df395a))
