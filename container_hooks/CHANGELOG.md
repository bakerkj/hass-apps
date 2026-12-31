# Changelog

## [0.1.8](https://github.com/bakerkj/hass-apps/compare/container_hooks-v0.1.7...container_hooks-v0.1.8) (2026-12-31)


### Miscellaneous Chores

* **base:** bring addons green on HA base 3.25 ([#718](https://github.com/bakerkj/hass-apps/issues/718)) ([5f57931](https://github.com/bakerkj/hass-apps/commit/5f5793135cb253cea047d077905a9cc79a5aba5c))

## [0.1.7](https://github.com/bakerkj/hass-apps/compare/container_hooks-v0.1.6...container_hooks-v0.1.7) (2026-12-19)


### Miscellaneous Chores

* **deps:** apk wave bump (python3=3.14.11-r0, nginx, ffmpeg, docker-cli, ...) without .python-version ([#684](https://github.com/bakerkj/hass-apps/issues/684)) ([20dcea5](https://github.com/bakerkj/hass-apps/commit/20dcea5b175c46fbe30a8d03d22e48e0c8c60779))
* **deps:** combined apk bump — python3 3.14.10-r1 + curl 8.23.0-r0 ([#614](https://github.com/bakerkj/hass-apps/issues/614)) ([19198ca](https://github.com/bakerkj/hass-apps/commit/19198caafa73aefa62b681751ce6b3c29a883f46))
* **deps:** update alpine apk packages ([#589](https://github.com/bakerkj/hass-apps/issues/589)) ([06f2736](https://github.com/bakerkj/hass-apps/commit/06f2736b513f20a146783b8d8fb4a13b2bfff52c))
* **deps:** update alpine apk packages ([#639](https://github.com/bakerkj/hass-apps/issues/639)) ([89edde4](https://github.com/bakerkj/hass-apps/commit/89edde4ac43864b61eed176c16d6185937aa3238))
* **deps:** update dependency docker-cli to v29.9.3-r0 ([#629](https://github.com/bakerkj/hass-apps/issues/629)) ([9566bec](https://github.com/bakerkj/hass-apps/commit/9566becb23fd7eae9224cabf26c5822e02e04ca5))
* **deps:** update dependency py3-pip to v26.1.2-r1 ([#657](https://github.com/bakerkj/hass-apps/issues/657)) ([9027bdc](https://github.com/bakerkj/hass-apps/commit/9027bdcdb4b1b38d38df26a0bdbf564d363164a2))
* **deps:** update dependency python3 to v3.14.10-r2 ([#658](https://github.com/bakerkj/hass-apps/issues/658)) ([d25e12f](https://github.com/bakerkj/hass-apps/commit/d25e12ffeb51e8830a1eca3c787e19de6353b63f))
* **deps:** update dependency uv to v0.11.19-r1 ([#597](https://github.com/bakerkj/hass-apps/issues/597)) ([cdafe94](https://github.com/bakerkj/hass-apps/commit/cdafe947cb4ea9eed07f1cd7b8eec2ca8ddf6ed2))

## [0.1.6](https://github.com/bakerkj/hass-apps/compare/container_hooks-v0.1.5...container_hooks-v0.1.6) (2026-10-19)


### Miscellaneous Chores

* **deps:** update alpine apk packages ([#544](https://github.com/bakerkj/hass-apps/issues/544)) ([130ecf0](https://github.com/bakerkj/hass-apps/commit/130ecf06be12e5b15a9efcc6c65bf73763b22ca7))
* **deps:** update alpine apk packages ([#579](https://github.com/bakerkj/hass-apps/issues/579)) ([c4d06e3](https://github.com/bakerkj/hass-apps/commit/c4d06e38490b58da66bd858344e94da6619eb8e1))

## [0.1.5](https://github.com/bakerkj/hass-apps/compare/container_hooks-v0.1.4...container_hooks-v0.1.5) (2026-09-20)


### Features

* **container_hooks:** publish per-target health via MQTT with two-signal detection ([#532](https://github.com/bakerkj/hass-apps/issues/532)) ([bfd1da0](https://github.com/bakerkj/hass-apps/commit/bfd1da0b6eb9fa58c1196cb1f29ba30d62aa7822))

## [0.1.4](https://github.com/bakerkj/hass-apps/compare/container_hooks-v0.1.3...container_hooks-v0.1.4) (2026-09-19)


### Bug Fixes

* **container_hooks:** move addon to system startup phase ([#530](https://github.com/bakerkj/hass-apps/issues/530)) ([ab37a45](https://github.com/bakerkj/hass-apps/commit/ab37a45c164bb399b3559f4663e92b8113f234a1))

## [0.1.3](https://github.com/bakerkj/hass-apps/compare/container_hooks-v0.1.2...container_hooks-v0.1.3) (2026-09-06)


### Miscellaneous Chores

* **deps:** update alpine apk packages ([#497](https://github.com/bakerkj/hass-apps/issues/497)) ([0c1ae23](https://github.com/bakerkj/hass-apps/commit/0c1ae231c08ce372f78aa3e656fd912274a99105))

## [0.1.2](https://github.com/bakerkj/hass-apps/compare/container_hooks-v0.1.1...container_hooks-v0.1.2) (2026-08-16)


### Bug Fixes

* **container_hooks:** log bytes shipped, not tar stream length ([#470](https://github.com/bakerkj/hass-apps/issues/470)) ([e3aa5af](https://github.com/bakerkj/hass-apps/commit/e3aa5af120f718614b705ba610f422f791236ffa))
* **container_hooks:** pin uv and py3-pip apk versions ([#412](https://github.com/bakerkj/hass-apps/issues/412)) ([fbab4a7](https://github.com/bakerkj/hass-apps/commit/fbab4a7f0b769ea6f20ebd4c6591e02d084bdffa))


### Miscellaneous Chores

* **deps:** update dependency python3 to v3.14.7-r0 ([#451](https://github.com/bakerkj/hass-apps/issues/451)) ([dccea21](https://github.com/bakerkj/hass-apps/commit/dccea21b978d96bc394dc60e21f3ff6c48116636))
* **deps:** update dependency python3 to v3.14.7-r1 ([#468](https://github.com/bakerkj/hass-apps/issues/468)) ([0eaea96](https://github.com/bakerkj/hass-apps/commit/0eaea9631fbc1facb14fb451e9efc7effdd2ec9f))


### Documentation

* **container_hooks:** container names are app_*, not addon_* ([#471](https://github.com/bakerkj/hass-apps/issues/471)) ([8c319dd](https://github.com/bakerkj/hass-apps/commit/8c319ddac57aa4bfac87829b22cf45262af65b18))


### Code Refactoring

* **tests:** let Dockerfile BUILD_FROM default be the single base pin ([#355](https://github.com/bakerkj/hass-apps/issues/355)) ([55c1efd](https://github.com/bakerkj/hass-apps/commit/55c1efd30e1650e08d687d671260b171d359e6b5))

## [0.1.1](https://github.com/bakerkj/hass-apps/compare/container_hooks-v0.1.0...container_hooks-v0.1.1) (2026-07-24)


### Miscellaneous Chores

* add per-addon .dockerignore and ship LICENSE in each image ([#302](https://github.com/bakerkj/hass-apps/issues/302)) ([b74f977](https://github.com/bakerkj/hass-apps/commit/b74f977af0ac684e864a88d9fdf64d5f62cef853))
* **deps:** update pre-commit hook astral-sh/ruff-pre-commit to v0.16.0 ([#331](https://github.com/bakerkj/hass-apps/issues/331)) ([6cc91f4](https://github.com/bakerkj/hass-apps/commit/6cc91f47b7c17f2b428b41288c403a9a1a3cdac5))
* harden shellcheck config and fix uncovered findings ([#310](https://github.com/bakerkj/hass-apps/issues/310)) ([868e4f2](https://github.com/bakerkj/hass-apps/commit/868e4f26a6a9bbb1d54fdb67e1d187ccec22bc8f))

## [0.1.0](https://github.com/bakerkj/hass-apps/compare/container_hooks-v0.0.2...container_hooks-v0.1.0) (2026-06-20)


### ⚠ BREAKING CHANGES

* **container_hooks:** ``watch_create_events`` is removed from the addon schema, the Options dataclass, the per-event dispatcher conditional, the Configuration log line, the README configuration table, the translations, and the e2e test write_options callsites. Existing options.json values for this key will be stripped by Supervisor on next save (schema rejects unknown keys) or surface a "ignoring unrecognized top-level key" warning in addon logs.

### Features

* **container_hooks:** always watch docker create events ([#258](https://github.com/bakerkj/hass-apps/issues/258)) ([3dfb11a](https://github.com/bakerkj/hass-apps/commit/3dfb11aa5e4ee026e773f882d019f16931f91d32))
* **container_hooks:** leading+trailing debounce; clarify scope ([#259](https://github.com/bakerkj/hass-apps/issues/259)) ([3669fd6](https://github.com/bakerkj/hass-apps/commit/3669fd610274047e98b24fc89e70ad1c130ba6a5))


### Bug Fixes

* **container_hooks:** derive own container id from /proc/self/mountinfo ([#256](https://github.com/bakerkj/hass-apps/issues/256)) ([88fc21e](https://github.com/bakerkj/hass-apps/commit/88fc21e5df8798cf1c6e32970a549bdbdbfb17c0))

## [0.0.2](https://github.com/bakerkj/hass-apps/compare/container_hooks-v0.0.1...container_hooks-v0.0.2) (2026-06-20)


### Features

* **container_hooks:** new addon for docker container lifecycle hooks ([#233](https://github.com/bakerkj/hass-apps/issues/233)) ([f682646](https://github.com/bakerkj/hass-apps/commit/f682646e9f58a2f752d5de692bf5e9808adb1b5a))


### Miscellaneous Chores

* **3.14:** drop redundant from __future__ import annotations ([#253](https://github.com/bakerkj/hass-apps/issues/253)) ([4eba832](https://github.com/bakerkj/hass-apps/commit/4eba832ce9136f7e1afc3b9ec9ecd975714eb60c))
* **deps:** update home-assistant base images to v3.24 ([#237](https://github.com/bakerkj/hass-apps/issues/237)) ([a9bf453](https://github.com/bakerkj/hass-apps/commit/a9bf4535753e15c7713530b20fbe836725184838))


### Code Refactoring

* per-addon test layout ([#239](https://github.com/bakerkj/hass-apps/issues/239)) ([bc5b93b](https://github.com/bakerkj/hass-apps/commit/bc5b93b60f31901d14f3bd0393289946e1eec1f2))

## Changelog
