# Changelog

## [0.1.9](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.1.8...dashboard_entity_proxy-v0.1.9) (2026-12-31)


### Miscellaneous Chores

* **base:** bring addons green on HA base 3.25 ([#718](https://github.com/bakerkj/hass-apps/issues/718)) ([5f57931](https://github.com/bakerkj/hass-apps/commit/5f5793135cb253cea047d077905a9cc79a5aba5c))

## [0.1.8](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.1.7...dashboard_entity_proxy-v0.1.8) (2026-12-19)


### Miscellaneous Chores

* **deps:** apk wave bump (python3=3.14.11-r0, nginx, ffmpeg, docker-cli, ...) without .python-version ([#684](https://github.com/bakerkj/hass-apps/issues/684)) ([20dcea5](https://github.com/bakerkj/hass-apps/commit/20dcea5b175c46fbe30a8d03d22e48e0c8c60779))
* **deps:** update alpine apk packages to v1.30.9-r0 ([#693](https://github.com/bakerkj/hass-apps/issues/693)) ([7d84b9e](https://github.com/bakerkj/hass-apps/commit/7d84b9e67477cabdcdeb22232228ec8c372f5962))

## [0.1.7](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.1.6...dashboard_entity_proxy-v0.1.7) (2026-12-04)


### Miscellaneous Chores

* **deps:** update alpine apk packages ([#676](https://github.com/bakerkj/hass-apps/issues/676)) ([0f629fb](https://github.com/bakerkj/hass-apps/commit/0f629fb2a1fc9dadb14cb83a88944b34fc3ca248))
* **deps:** update alpine apk packages to v1.30.8-r0 ([#661](https://github.com/bakerkj/hass-apps/issues/661)) ([99a0ca9](https://github.com/bakerkj/hass-apps/commit/99a0ca95574092403c535094ade2c1e2fa1e2e00))
* **deps:** update dependency python3 to v3.14.10-r2 ([#658](https://github.com/bakerkj/hass-apps/issues/658)) ([d25e12f](https://github.com/bakerkj/hass-apps/commit/d25e12ffeb51e8830a1eca3c787e19de6353b63f))

## [0.1.6](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.1.5...dashboard_entity_proxy-v0.1.6) (2026-11-20)


### Miscellaneous Chores

* **deps:** combined apk bump — python3 3.14.10-r1 + curl 8.23.0-r0 ([#614](https://github.com/bakerkj/hass-apps/issues/614)) ([19198ca](https://github.com/bakerkj/hass-apps/commit/19198caafa73aefa62b681751ce6b3c29a883f46))
* **deps:** update alpine apk packages ([#544](https://github.com/bakerkj/hass-apps/issues/544)) ([130ecf0](https://github.com/bakerkj/hass-apps/commit/130ecf06be12e5b15a9efcc6c65bf73763b22ca7))
* **deps:** update alpine apk packages ([#589](https://github.com/bakerkj/hass-apps/issues/589)) ([06f2736](https://github.com/bakerkj/hass-apps/commit/06f2736b513f20a146783b8d8fb4a13b2bfff52c))
* **deps:** update alpine apk packages to v1.30.7-r0 ([#647](https://github.com/bakerkj/hass-apps/issues/647)) ([f6f7fc0](https://github.com/bakerkj/hass-apps/commit/f6f7fc056f31b08433db2384cc46bb7b31f7f44f))

## [0.1.5](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.1.4...dashboard_entity_proxy-v0.1.5) (2026-08-21)


### Miscellaneous Chores

* **deps:** update dependency python3 to v3.14.7-r0 ([#451](https://github.com/bakerkj/hass-apps/issues/451)) ([dccea21](https://github.com/bakerkj/hass-apps/commit/dccea21b978d96bc394dc60e21f3ff6c48116636))
* **deps:** update dependency python3 to v3.14.7-r1 ([#468](https://github.com/bakerkj/hass-apps/issues/468)) ([0eaea96](https://github.com/bakerkj/hass-apps/commit/0eaea9631fbc1facb14fb451e9efc7effdd2ec9f))


### Code Refactoring

* **dashboard_entity_proxy:** drive e2e stack via docker compose ([#358](https://github.com/bakerkj/hass-apps/issues/358)) ([de90fb8](https://github.com/bakerkj/hass-apps/commit/de90fb82eab2b3c72729c4a3aaa9ce4af0d3869c))
* **tests:** let Dockerfile BUILD_FROM default be the single base pin ([#355](https://github.com/bakerkj/hass-apps/issues/355)) ([55c1efd](https://github.com/bakerkj/hass-apps/commit/55c1efd30e1650e08d687d671260b171d359e6b5))


### Tests

* **dashboard_entity_proxy:** clean up hostname ([#366](https://github.com/bakerkj/hass-apps/issues/366)) ([016b6c6](https://github.com/bakerkj/hass-apps/commit/016b6c614329843dbc4b32cbebe8854975c0c4d8))
* fix aiohttp and sqlite ResourceWarning in test suites ([#348](https://github.com/bakerkj/hass-apps/issues/348)) ([d1f9186](https://github.com/bakerkj/hass-apps/commit/d1f9186a4f8c1393e3ffc57b8910e0774fc3ff53))


### Continuous Integration

* **tests:** drop dep-proxy HA image cache; add fixture bring-up prints ([#353](https://github.com/bakerkj/hass-apps/issues/353)) ([2ab52ba](https://github.com/bakerkj/hass-apps/commit/2ab52baa00a38fe212905bc46e78761bfc0cebc9))

## [0.1.4](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.1.3...dashboard_entity_proxy-v0.1.4) (2026-07-24)


### Miscellaneous Chores

* add per-addon .dockerignore and ship LICENSE in each image ([#302](https://github.com/bakerkj/hass-apps/issues/302)) ([b74f977](https://github.com/bakerkj/hass-apps/commit/b74f977af0ac684e864a88d9fdf64d5f62cef853))
* **deps:** update alpine apk packages to v1.30.3-r0 ([#272](https://github.com/bakerkj/hass-apps/issues/272)) ([07b769a](https://github.com/bakerkj/hass-apps/commit/07b769a4809c4906c1aad200931f6b68b13340b1))
* **deps:** update alpine apk packages to v1.30.4-r0 ([#326](https://github.com/bakerkj/hass-apps/issues/326)) ([7ef0c36](https://github.com/bakerkj/hass-apps/commit/7ef0c36c864a0176a7f67cc97ee7c5315963c1de))
* **deps:** update alpine apk packages to v1.30.4-r1 ([#334](https://github.com/bakerkj/hass-apps/issues/334)) ([5e499e8](https://github.com/bakerkj/hass-apps/commit/5e499e8e110f77171c0400a46dfab7132fb2093e))
* **deps:** update pre-commit hook astral-sh/ruff-pre-commit to v0.16.0 ([#331](https://github.com/bakerkj/hass-apps/issues/331)) ([6cc91f4](https://github.com/bakerkj/hass-apps/commit/6cc91f47b7c17f2b428b41288c403a9a1a3cdac5))
* harden shellcheck config and fix uncovered findings ([#310](https://github.com/bakerkj/hass-apps/issues/310)) ([868e4f2](https://github.com/bakerkj/hass-apps/commit/868e4f26a6a9bbb1d54fdb67e1d187ccec22bc8f))


### Continuous Integration

* **tests:** unify per-addon test jobs under the e2e marker ([#255](https://github.com/bakerkj/hass-apps/issues/255)) ([1cdcd72](https://github.com/bakerkj/hass-apps/commit/1cdcd725b314347777612df3c8ea2473825d5d2c))

## [0.1.3](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.1.2...dashboard_entity_proxy-v0.1.3) (2026-06-20)


### Miscellaneous Chores

* **3.14:** drop redundant from __future__ import annotations ([#253](https://github.com/bakerkj/hass-apps/issues/253)) ([4eba832](https://github.com/bakerkj/hass-apps/commit/4eba832ce9136f7e1afc3b9ec9ecd975714eb60c))
* **deps:** update home-assistant base images to v3.24 ([#237](https://github.com/bakerkj/hass-apps/issues/237)) ([a9bf453](https://github.com/bakerkj/hass-apps/commit/a9bf4535753e15c7713530b20fbe836725184838))


### Code Refactoring

* per-addon test layout ([#239](https://github.com/bakerkj/hass-apps/issues/239)) ([bc5b93b](https://github.com/bakerkj/hass-apps/commit/bc5b93b60f31901d14f3bd0393289946e1eec1f2))


### Tests

* **dep:** replace asyncio.get_event_loop() with get_running_loop() ([#252](https://github.com/bakerkj/hass-apps/issues/252)) ([eb68424](https://github.com/bakerkj/hass-apps/commit/eb68424d6587e6ee1f07f2319ee0eacc93f088db))

## [0.1.2](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.1.1...dashboard_entity_proxy-v0.1.2) (2026-06-16)


### Features

* **dashboard_entity_proxy:** drop dashboard_url_path; client seeds scope ([#229](https://github.com/bakerkj/hass-apps/issues/229)) ([067db33](https://github.com/bakerkj/hass-apps/commit/067db333d1ea3315e78899cd5f83dd3af38e985b))
* **dashboard_entity_proxy:** name dashboard in scope fallback warnings; uncap status sample ([#227](https://github.com/bakerkj/hass-apps/issues/227)) ([32bd553](https://github.com/bakerkj/hass-apps/commit/32bd553081d7ee246a89425c25845303ab53038a))
* **dashboard_entity_proxy:** per-session connect, scope-ready, disconnect logs ([#230](https://github.com/bakerkj/hass-apps/issues/230)) ([a38d399](https://github.com/bakerkj/hass-apps/commit/a38d399fc5bd1e94f32a295f805129dd0a9b5d09))
* **dashboard_entity_proxy:** richer tunnel cards in the status UI ([#232](https://github.com/bakerkj/hass-apps/issues/232)) ([3bc677c](https://github.com/bakerkj/hass-apps/commit/3bc677cab4a16bbf328c8adb9635d5b48e9a29f2))


### Bug Fixes

* **dashboard_entity_proxy:** WS tunnel Origin rewrite for upstream check_origin ([#231](https://github.com/bakerkj/hass-apps/issues/231)) ([bf5cc5e](https://github.com/bakerkj/hass-apps/commit/bf5cc5ef8aeea527a83a968da183af8e6b56fd21))

## [0.1.1](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.1.0...dashboard_entity_proxy-v0.1.1) (2026-06-16)


### Features

* **dashboard_entity_proxy:** gate access logging on log_level=DEBUG ([#226](https://github.com/bakerkj/hass-apps/issues/226)) ([6b7aeeb](https://github.com/bakerkj/hass-apps/commit/6b7aeebc88354c1a1b98bb667a36ceb8827a4837))


### Styles

* **dashboard_entity_proxy:** emphasise hostname over IP in status UI ([#224](https://github.com/bakerkj/hass-apps/issues/224)) ([1cd630c](https://github.com/bakerkj/hass-apps/commit/1cd630c0e1a454939e091cbba4d48862340f992b))

## [0.1.0](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.0.3...dashboard_entity_proxy-v0.1.0) (2026-06-16)


### ⚠ BREAKING CHANGES

* **dashboard_entity_proxy:** anyone who created a customization file at the previous default ``/config/dashboard_entity_proxy.yaml`` needs to move it. From HA's own filesystem view nothing moves — only the path the addon option now defaults to changes — but the option must be updated if it was left at the old default.

### Bug Fixes

* **dashboard_entity_proxy:** migrate map from config to homeassistant_config ([#222](https://github.com/bakerkj/hass-apps/issues/222)) ([03dfbe3](https://github.com/bakerkj/hass-apps/commit/03dfbe3f2cc345e4b3ccbbe6d0a8a3d6cfc03108))

## [0.0.3](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.0.2...dashboard_entity_proxy-v0.0.3) (2026-06-16)


### Features

* **dashboard_entity_proxy:** default customization_file to /config/dashboard_entity_proxy.yaml ([#218](https://github.com/bakerkj/hass-apps/issues/218)) ([606a8a1](https://github.com/bakerkj/hass-apps/commit/606a8a1b669afb1887517c6f43206371f9260b1c))
* **dashboard_entity_proxy:** show reverse-DNS hostname in status UI ([#220](https://github.com/bakerkj/hass-apps/issues/220)) ([4a68a3b](https://github.com/bakerkj/hass-apps/commit/4a68a3b72fef3b6860afba01cb55d94ad57caed8))

## [0.0.2](https://github.com/bakerkj/hass-apps/compare/dashboard_entity_proxy-v0.0.1...dashboard_entity_proxy-v0.0.2) (2026-06-14)


### Bug Fixes

* **dashboard_entity_proxy:** raise OUTBOUND_BUFFER + add queue diagnostics ([#213](https://github.com/bakerkj/hass-apps/issues/213)) ([7ebdcbf](https://github.com/bakerkj/hass-apps/commit/7ebdcbf6f9a91785098f31c965a848401f461267))

## 0.0.1 (2026-06-14)


### Features

* **dashboard_entity_proxy:** introduce the addon ([#208](https://github.com/bakerkj/hass-apps/issues/208)) ([58549eb](https://github.com/bakerkj/hass-apps/commit/58549eb57aba18a6e39b1426e5ac43091d58e0bd))
