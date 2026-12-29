# oh-my-monitoring

리눅스 서버 여러 대와 맥 자신의 상태를 맥 한 대에서 보는 아주 가벼운 모니터링 도구입니다. Rust로 만들었습니다.

- **서버에서 혼자 기록합니다.** 에이전트는 systemd 서비스로 돌며 1분 평균을 30일 동안 서버에 남깁니다. 재부팅해도 자동으로 켜집니다.
- **화면을 볼 때만 데이터를 받습니다.** 브라우저를 열면 패널이 접속해 밀린 기록을 한 번에 받고, 3초마다 실시간 값을 이어 받습니다. 화면을 닫으면 연결을 끊습니다.
- **서버에 새 포트를 열지 않습니다.** 값은 이미 쓰고 있는 SSH로만 오갑니다.
- CPU, 메모리, 부하, 스왑, 네트워크, 디스크 입출력과 용량, 프로세스, 도커 컨테이너를 보여 줍니다.
- 주의(80% 이상)나 위험(90% 이상), 컨테이너 문제, 연결 끊김이 있는 동안 그 서버가 속한 워크스페이스에 빨간 점이 나타납니다.
- 서버 한 대가 패널 하나이고, 1~4열로 놓거나 워크스페이스로 나눌 수 있습니다. 창 크기에 맞춰 줄어들어 세로 스크롤이 생기지 않습니다. 테마는 라이트 3가지, 다크 3가지입니다.

## 구조

```text
리눅스 서버                                      맥
┌──────────────────────────────┐            ┌──────────────────────────┐
│ omm-agent record (서비스)    │            │ omm-panel (launchd)      │
│   └ 1분 평균 → 서버의 CSV    │   SSH      │   ├ 받은 기록 → CSV      │
│ omm-agent stream ────────────┼───────────▶│   └ 웹 화면 ──▶ 브라우저 │
│   화면을 보는 동안만 실행    │            │                          │
└──────────────────────────────┘            └──────────────────────────┘
```

| 폴더 | 내용 |
|---|---|
| `agent/` | 수집 에이전트. 리눅스에서는 `/proc`, cgroup, 도커 소켓을, 맥에서는 시스템 함수와 `ps`, 도커 소켓을 읽습니다. |
| `panel/` | 맥에서 도는 패널과 웹 화면(`panel/src/index.html`) |
| `record/` | 에이전트와 패널이 함께 쓰는 기록 형식 |
| `omm` | 서버와 워크스페이스를 관리하는 명령 |

## 필요한 것

- 서버: Linux x86_64 또는 aarch64, systemd. `~/.ssh/config`에 등록돼 비밀번호 없이 접속돼야 합니다.
- 맥: Rust(rustup), Python 3

> [!NOTE]
> 빌드와 설치 스크립트는 만든 사람의 맥에 맞춰져 있습니다. 다른 곳에서 쓰려면 아래 값을 먼저 고쳐야 합니다.
>
> - `cargo.sh`, `install.sh`, `omm`, `.cargo/config.toml`: 빌드 폴더(`/Volumes/Backups/…`)
> - `install.sh`: 서명 인증서. 기록 폴더가 내장 디스크에 있으면 서명하는 부분을 빼도 됩니다.
> - `com.dev.oh-my-monitoring.plist`: 주소와 포트, 실행 파일과 기록 폴더의 경로

## 서버와 워크스페이스

```sh
./omm add <SSH 호스트> -w <워크스페이스> -n <화면 이름>   # 에이전트 설치와 서비스 등록까지. -w, -n은 생략 가능
./omm move <SSH 호스트> <워크스페이스>
./omm remove <SSH 호스트>
./omm list
```

패널이 도는 맥 자신은 `localhost`라는 이름으로 추가합니다. SSH를 거치지 않고, systemd 대신 launchd 서비스(`com.dev.oh-my-monitoring.agent`)로 등록합니다.

```sh
./omm add localhost -w <워크스페이스> -n <화면 이름>
```

맥의 메모리 사용량은 활성 상태 보기의 «사용된 메모리»처럼 앱, 고정, 압축을 더한 값입니다. 입출력 대기와 스틸은 macOS에 없어 사용자·시스템 비율을 대신 보여 줍니다.

등록한 서버의 자리는 화면 위쪽의 «배치»에서도 바꿀 수 있습니다. 끌어서 다른 워크스페이스로 옮기거나, 순서를 바꾸거나, 새 워크스페이스로 분리하거나, 워크스페이스 이름을 고친 뒤 저장합니다. 비게 된 워크스페이스는 사라집니다.

구성은 `servers.json`에 있습니다. 실제 서버 이름이 들어가므로 저장소에는 올리지 않으며, 첫 `./omm add` 때 만들어집니다. 직접 고쳐도 되고, 패널이 2초 안에 스스로 반영합니다.

`add`는 서버에 아래의 것만 만듭니다. 모두 접속한 계정의 홈 폴더 안이고, 재부팅 뒤 자동 시작에 필요한 `loginctl enable-linger`를 켭니다(서버에 따라 이것만 sudo를 씁니다).

- `~/.local/bin/omm-agent`
- `~/.config/systemd/user/omm-agent.service`
- `~/.local/state/omm-agent/`(기록)

## 앱으로 설치

PWA 매니페스트와 아이콘이 들어 있어 브라우저 탭이 아닌 별도 창으로 쓸 수 있습니다. 데이터가 실시간이라 오프라인 기능은 없습니다.

[Omarchy](https://omarchy.org)에서는 터미널에서 다음을 실행하면 앱 실행기(`Super` + `Space`)에 나타납니다. 주소는 plist에 정한 것으로 바꾸세요.

```sh
omarchy-webapp-install "Server Monitor" http://192.168.1.8:8900 http://192.168.1.8:8900/icon-512.png
```

아이콘 원본은 `panel/src/app/icon.svg`이고, `icon-512.png`는 거기서 뽑은 것입니다.

## 기록

1분 평균을 날짜별 CSV로 남깁니다. 서버에는 `~/.local/state/omm-agent/<날짜>.csv`, 맥에는 plist의 `--data` 폴더 아래 `<서버>/<날짜>.csv`입니다. 날짜는 UTC이고, 서버 한 대에 하루 약 65KB입니다. 양쪽 모두 30일이 지난 파일은 자동으로 지웁니다(`record/src/lib.rs`의 `KEEP_DAYS`).

열은 시각(초), CPU %, 메모리 %, 수신, 송신, 읽기, 쓰기(초당 바이트) 순서입니다.

맥에 있는 마지막 기록 뒤의 것만 받으므로, 화면을 30일 안에 한 번만 열어도 빈 구간이 없습니다. 맥의 기록 폴더가 있는 디스크가 빠져 있으면 메모리에 들고 있다가 다시 연결되면 씁니다.

## 빌드와 설치

```sh
./cargo.sh test       # 테스트
./install.sh          # 모든 서버의 에이전트와 맥의 패널을 다시 빌드해 설치
./install.sh agent    # 에이전트만
./install.sh panel    # 패널만
```

## 보안

- 화면에는 로그인이 없습니다. 믿을 수 있는 내부망 주소에만 열고, 인터넷에 공개하지 마세요.
- 패널은 읽기 요청과 «배치» 저장만 받고, 지정한 주소가 아닌 Host로 온 요청은 거절합니다.
- «배치»로는 등록된 서버의 자리만 바꿀 수 있습니다. 서버를 더하거나 빼는 일은 맥의 터미널에서만 됩니다. 다른 사이트에서 보낸 저장 요청은 거절합니다.
- 프로세스는 이름만 보냅니다. 비밀번호가 들어 있을 수 있는 명령줄 인자는 보내지 않습니다.

## 상태 확인과 제거

```sh
# 서버에서
systemctl --user status omm-agent
journalctl --user -u omm-agent

# 서버에서 지우기(기록 포함)
systemctl --user disable --now omm-agent
rm -r ~/.config/systemd/user/omm-agent.service ~/.local/bin/omm-agent ~/.local/state/omm-agent

# 맥 자신을 추가했다면, 맥에서 에이전트 지우기(기록 포함)
launchctl bootout gui/$(id -u)/com.dev.oh-my-monitoring.agent
rm -r ~/Library/LaunchAgents/com.dev.oh-my-monitoring.agent.plist ~/.local/bin/omm-agent ~/.local/state/omm-agent

# 맥에서 패널 끄고 지우기
launchctl bootout gui/$(id -u)/com.dev.oh-my-monitoring
rm ~/Library/LaunchAgents/com.dev.oh-my-monitoring.plist
```

## 라이선스

[MIT](LICENSE)
