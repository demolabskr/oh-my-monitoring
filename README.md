# oh-my-monitoring

리눅스 서버들의 상태를 맥미니에서 보는 가벼운 모니터링 도구입니다. Rust로 만들었습니다.

- 화면: <http://192.168.1.8:8900> (이 주소에서만 열리며, 로그인은 없습니다)
- `agent/`: 서버의 `~/.local/bin/omm-agent`. `/proc`, cgroup, 도커 소켓을 읽어 JSON 한 줄씩 출력합니다. 누가 화면을 보고 있으면 3초, 아무도 안 보면 10초 간격입니다(`panel/src/main.rs`의 `WATCHED`, `IDLE`). 포트를 열거나 파일을 쓰지 않습니다.
- `panel/`: 맥미니에서 launchd(`com.dev.oh-my-monitoring`)로 늘 켜져 있습니다. 서버마다 SSH(압축)로 에이전트를 실행해 값을 받고, 끊기면 5초마다 다시 접속합니다. 화면에는 새 값이 오는 즉시 밀어 줍니다(SSE).

## 서버와 워크스페이스

```sh
./omm add <SSH 호스트> -w <워크스페이스> -n <화면 이름>   # 에이전트 설치까지. -w, -n은 생략 가능
./omm move <SSH 호스트> <워크스페이스>
./omm remove <SSH 호스트>
./omm list
```

구성은 `servers.json`에 있습니다. 실제 서버 이름이 들어가므로 저장소에는 올리지 않으며, 첫 `./omm add` 때 만들어집니다. 직접 고쳐도 되고, 패널이 2초 안에 스스로 반영합니다. 없는 워크스페이스 이름을 쓰면 새로 만들어집니다. 서버는 Linux x86_64여야 하고, `~/.ssh/config`에서 비밀번호 없이 접속돼야 합니다.

테마, 열 수, 기간, 보던 워크스페이스는 브라우저마다 기억합니다.

## 기록

1분 평균을 `/Volumes/Storages/oh-my-monitoring/<서버>/<날짜>.csv`에 남깁니다(날짜는 UTC, 서버 한 대에 하루 약 65KB). 30일이 지난 파일은 자동으로 지웁니다(`store.rs`의 `KEEP_DAYS`). 받은 값 그대로는 최근 1시간만 메모리에 둡니다. 외장이 빠져 있으면 메모리에 들고 있다가 다시 연결되면 씁니다.

열은 시각(초), CPU %, 메모리 %, 수신, 송신, 읽기, 쓰기(초당 바이트) 순서입니다.

## 빌드와 설치

```sh
./cargo.sh test       # 테스트
./install.sh          # 모든 서버의 에이전트와 맥미니 패널을 다시 빌드해 설치
./install.sh agent    # 에이전트만
./install.sh panel    # 패널만
```

빌드 결과, 크레이트, 리눅스용 툴체인은 모두 외장 `/Volumes/Backups/insights-video-maker/build`에 있습니다. 내장에는 소스와 패널 실행 파일(`bin/`)만 남습니다. 주소와 포트, 기록 폴더는 `com.dev.oh-my-monitoring.plist`에서 바꿉니다.

## 끄기와 지우기

```sh
launchctl bootout gui/$(id -u)/com.dev.oh-my-monitoring
rm ~/Library/LaunchAgents/com.dev.oh-my-monitoring.plist
ssh <SSH 호스트> 'rm ~/.local/bin/omm-agent'
```
