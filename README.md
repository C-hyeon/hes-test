# HES(Hybrid Event Synchronization) Algorithm

## Definition
HTTP 양방향 통신 기법 중 '요청-지연-응답' 구조인 **Long Polling 방식**과 Cloud Firestore의 **gRPC Streaming 방식**을 유기적으로 결합하여, 양방향 통신 성능을 최적화시킨 알고리즘
- *Client - Server* : **Long Polling**

- *Server - Database* : **gRPC Streaming**

---

## 1st Optimization
- **_Listener_ 해제** 로직 구체화
> 변경 이벤트 응답 시 / 10분 타임아웃 시 / 클라이언트 *Streaming* 해제 요청 시

- *TCP PORT EXHAUSTION* 방지 서버와 클라이언트 간의 연결 유지 및 타임아웃 설정
```javascript
    // server/index.js
    server.keepAliveTimeout = 610000;
    server.headersTimeout = 620000;
    server.requestTimeout = 630000;
```
> ※ **_TCP PORT EXHAUSTION_** : OS 내 짧은 시간 동안 빈번한 연결-해제 반복 시, *TIME_WAIT* 상태의 소켓이 누적되어 발생하는 PORT 고갈 현상

- *Back-Off* 설정 : 네트워크 오류 혹은 서버 다운 시 클라이언트에서 3초 대기 후 서버와의 재연결 시도 반복

### The Problem of 1st optimization
- 클라이언트 요청마다 '*Snapshot*'을 새로 생성하는 구조
> 클라이언트 N명 당 Firestore 연결도 N개 생성되어, **DB 성능 저하**

- 데이터 변경이 감지되면 해당 데이터가 저장된 Document 전체 전송
> 데이터 크기가 크거나 변경 빈도가 빈번할 경우, **불필요한 트래픽 발생**

- 클라이언트 응답 후 재요청 사이의 짧은 간격 동안 서버 데이터가 변할 경우, 해당 **변경사항이 무시되는 오류** 발생

- 3초 주기의 *Back-Off*의 경우, 오류 발생 후 재연결 시도에 대한 요청 폭풍 현상으로 인해 **서버 다운 발생**

---

## 2nd Optimization
- 전역 상태 변수 설정 및 *Snapshot* 생성 구조 수정
```javascript
    // server/routes/hes2.js
    const state = {
        seq: 0,                 // 변경 발생 시 서버 측 버전
        latestData: null,       // 최신 문서 데이터
        initialized: false,     // 첫 snapshot 처리
        watchers: new Map(),    // 현재 응답 대기 중인 객체
        unsubscribe: null,      // Firestore Listener 핸들
        sweepTimer: null,       // Timeout Sweeper 핸들
    };
```
> - 클라이언트 수 상관없이 **Firestore 연결(_Listener 수_)**은 무조건 하나로 유지
> - 변경사항 발생 시 '*state.watchers*'에 등록된 모든 클라이언트에 동시 응답 처리

- **버전 *Sequence* 제어**
> - 서버 내 데이터 변경 시 Seq 값 증가 후 **가장 마지막 버전 Seq 유지**
> - '**클라이언트 버전 Since < 현재 버전 Seq**' 일 경우 즉시 최신 데이터를 전송함으로써, 이벤트 유실 차단

- **데이터 전송 방식 변경**(**전체 전송** → **부분 패치** 전송)
> - *buildPatch Function* : 이전 *Prev* 데이터와 새 *Next* 데이터를 비교하여, 변경점만 찾아내는 *Diff* 함수
> - 해당 함수를 활용하여 *Patch* 조각 생성 및 **버전 _Seq_ 값 1 상승 후 응답 처리**
> - 클라이언트는 해당 *Patch*를 받아서 기존 데이터와 병합 진행함으로써, **데이터 전송량 최소화**

- **Exponential Back-Off** 추가
```javascript
    // src/utils/Hes2.jsx
    const calcBackoffDelay = (baseMs) => {
        const attempt = retryRef.current;
        const exp = clamp(2 ** attempt, 1, 32);
        const jitter = 0.6 + Math.random() * 0.8;
        return Math.floor(baseMs * exp * jitter);
    };
```
> - **대기 시간 = 기본 시간 $\times$ $n^2$ $\times$ 무작위 수(_Jitter_, 0.6 ~ 1.4)**
> - 클라이언트-서버 연결 실패 시 해당 함수를 활용해 *Back-Off*를 점진적으로 증가시키는 함수 추가 및 적용

- *useEffect Hook*을 활용해 컴포넌트 언마운트 및 재요청 시 이전 요청은 즉시 취소하는 *Controller* 적용

- 네트워크 오류 및 서버 다운 후 재연결 시, 전체 데이터를 **일괄 요청**하는 조건문 추가

### The Problem of 2nd optimization
- **_Patch_ 함수**로 인해 클라이언트는 *Patch*를 받아서 기존 데이터에 병합을 진행하는 구조
> 변경점 분리 및 *Patch* 조각 생성 함수로 인해, 서버 내부 처리 속도 상승

- 기존 버전 관리 담당 *Sequence* 값을 일반 변수가 아닌, **타임스탬프로 변경** 요망
> **이벤트 버전** 관리 체계화 필요

---

## 3rd Optimization
- **Sequence 값을 타임스탬프로 변경 적용**
```javascript
    // server/routes/hes2.js
    const now = Date.now();     // 타임스탬프 변수 설정
    if (now <= state.seq) {
        state.seq += 1;
    } else {
        state.seq = now;        // 최신 버전에 현재 타임스탬프 적용
    }
```
> - 초기 *Sequence* 값 : 0 / 이후 대기 & 변경된 *Sequence* 값 : 현재 타임스탬프 적용
> - 연산이 매우 빨라 현재 시간이 이전 *Sequence* 값보다 작거나 같을 경우, **강제로 1ms 덧셈 적용**

- 이벤트 버전 관리를 **페이징 기법**으로 변경 적용(바로 이전 버전 + 최신 버전 관리)
```javascript
    // server/routes/hes2.js
    const prevData = state.latestData;
    const prevSeq = state.seq;

    const patch = buildPatch(prevData, nextData);
    const hasChanges = Object.keys(patch.set).length > 0 || patch.unset.length > 0;
    if (!hasChanges) return;

    state.lastPatchInfo = {
        fromSeq: prevSeq,
        toSeq: state.seq,
        patch: patch
    };
```
> '**바로 이전 _Sequence_ 번호 + 최신 _Sequence_ 번호 + 변화된 _Patch_ 내용**'을 **_lastPatchInfo_** 리스트로 관리

- 보안성을 강화하고자, 허용된 필드 정보만 송수신하고 나머지는 일괄 삭제하는 데이터 **화이트리스트 방식** 적용

---

# Control Group : WebSocket

## Definition
RFC 6455 표준으로 정의된 프로토콜로, 다음과 같은 핵심 특징을 지님
- **양방향 통신** : 클라이언트와 서버가 상호 데이터 송수신 가능

- **실시간성** : *HTTP Polling* 방식처럼 주기적으로 서버에 데이터 요청 없이, 데이터 즉시 전송

- **단일 _TCP_ 연결** : 최초 접속 시 하나의 *TCP* 연결을 맺고, 위 연결을 계속 유지하여 통신

- **프로토콜** : (일반) **_ws://_** 또는 (SSL/TLS) **_wss://_** 스키마 사용

---

## Structure
'**① _Handshake_** / **② _Data Transfer_** / **③ _Close_**' 3단계로 구성

### 1. Handshake
- *Client Request(HTTP)*
```
{GET /chat HTTP/1.1} {Host: example.com} {Upgrade: websocket} {Connection: Upgrade} {Sec-WebSocket-Key: [암호화된 키]}
```

- *Server Response(HTTP 101)* : **_{101 Switching Protocols}_** 상태 코드 전송
```
{HTTP/1.1 101 Switching Protocols} {Upgrade: websocket} {Connection: Upgrade} {Sec-WebSocket-Accept: [계산된 키]}
```

### 2. Data Transfer
*Handshake* 성공 시 HTTP 연결은 *WebSocket* 연결로 전환 후 **_HTTP Header_ 없이 _Frame_ 단위로 데이터 송수신**
- **_Text Frame_** : JSON 문자열이나 일반 텍스트 데이터

- **_Binary Frame_** : 이미지, 파일 등 바이너리 데이터

- **_Ping/Pong_** : 연결 유지 확인용 Heartbeat 신호

### 3. Close
클라이언트나 서버 중 한쪽이 연결 끊기를 요청할 경우 *Close Frame* 전송 후 *TCP* 연결 종료

---

## Security Vulnerability

### MitM
※ **중간자 공격(_Man-in-the Middle, MitM_)** : 공격자가 클라이언트-서버 사이의 통신 경로에 몰래 끼어들어, 송수신 데이터 도청 및 변조하는 보안 공격
- ws:// 프로토콜을 사용할 경우

- **_SSL Stripping_** : 공격자가 프로토콜을 wss://에서 ws://로 다운그레이드 시킬 경우

- 공격자가 기존 사용자의 네트워크 설정을 조작하여, 자신의 악성 프록시를 거치게 한 다음 **가짜 인증서를 통해** 연결을 맺도록 강제할 경우

#### 방어 대책
- **_TLS(Transport Layer Security, 전송계층보안)_** : wss://는 데이터 자체가 암호화되어 공격자가 패킷을 가로채도 내용을 알 수 없으니, 무조건 wss:// 프로토콜 사용

- **_HSTS(HTTP Strict Transport Security)_** : 브라우저가 강제로 wss:// 프로토콜 연결만 시도하게 하여, SSL Stripping 공격 예방

- **_Certificate Pinning_** : 해당 인증서가 진짜 인증서인지 재차 확인하는 Pinning 기술 적용

### CSWSH
※ **_CSWSH(Cross-Site WebSocket Hijacking)_** : 공격자가 피해자의 브라우저를 통해 보안이 취약한 *WebSocket* 서버와 몰래 연결을 맺고, 피해자의 권한으로 양방향 통신을 가로채거나 조작하는 보안 공격
1. 피해자가 *WebSocket* 기술이 적용된 사이트 A에 첫 로그인 진행

2. 서버 → 클라이언트로 사이트 A에 대한 피해자 정보 쿠키 전송 후 브라우저 내 해당 쿠키 저장

3. 위 상태에서 피해자가 악성 사이트 B 접속 시, **악성코드(사이트 A의 _WebSocket_ 서버 연결 시도)** 자동 실행

4. 기존 브라우저 내 저장되어 있던 사이트 A의 피해자 쿠키도 함께 붙여서 사이트 A 연결 요청

5. 사이트 A 서버는 해당 요청을 받고, **쿠키 검증만 하고** *WebSocket* 연결 성립 진행

6. **Hijacking 성공!**

#### 취약점 사례
※ *Jenkins* : CI/CD 파이프라인 구축에 용이한 오픈소스 자동화 서버
1. **CVE-2024-23897** : 구 버전 *Jenkins*에서 인증 없이 임의의 파일에 대해 '읽기 전용' 권한을 부여 받을 수 있는 취약점

2. **CVE-2024-23898** : *jenkins-cli.jar* 사용해 CLI 명령 실행 시 **원본 유효성 검증(_CSRF Token & Origin Header_)**이 없어 발생한 취약점

#### 방어 대책
- **_Origin Header_ 검증 미들웨어** 설계 필요
> *WebSocket Handshaking* 요청 시, *HTTP Header*의 *Origin* 값 확인 필요(신뢰할 수 있는 도메인만 요청 허용)

- 쿠키 기반 인증 뿐만 아니라, *Handshaking* 과정에서 **_CSRF Token_ 방식을 도입**하여 유효성 검증 과정 필요

### DoS
※ **서비스 거부 공격(_Denial of Service, DoS_)**
- **_Connection Exhaustion_** : 공격자가 악성코드를 돌려 수십 수백만 개의 *WebSocket* 연결을 맺고, 아무런 행동을 취하지 않는 공격
> 서버는 더이상 정상 사용자와의 **소켓 연결을 맺을 수 없음**

- **_Oversize Payload Attack_** : 매우 긴 문자열이나 거대한 바이너리 데이터를 WebSo*cket 메시지로 전송하는 공격
> 서버는 해당 메시지를 파싱하다 **메모리 부족으로 다운 발생**

#### 방어 대책
- **_Rate Limiting_** : IP 당 연결 수 제한, 시간 당 메시지 전송 수 제한

- **_Payload Size Limit_** : 메시지 하나 당 최대 크기 제한

---

## 방어 대책의 문제점 (HES 알고리즘 장점 부각용)
- **_CSRF_** 방어 대책
> 서버 내부 로직 과다로 서버 자체가 무거워져, 내부 처리 속도 급격히 느려짐

- **_DoS_** 방어 대책
> - 제한에 걸려 연결이 끊겼을 때, 클라이언트가 자동으로 재연결 시도하는 과정에서 동시 재연결 요청 폭주로 인해 **트래픽이 폭증**하고, **서버 부하도도 급격히 증가**
> - 대형 이벤트 *Snapshot* 같은 메시지를 송수신할 경우엔 정상 사용자가 송신한 정상 메시지 임에도 **공격으로 간주해 거절되는 문제**(최대 크기 제한 기준 불분명)
> - 제한 탐지 로직 증가로 인해 서버 내부 **처리 속도 느려짐**

---

# Test Environment

### Hardware
- _**OS** : Windows 11 Pro 25h2_
- _**CPU** : AMD Ryzen 5 7600X 6-Core Processor_
- _**RAM** : 32GB DDR5_
- _**Network** : Wired LAN(Ethernet)_
- _**Internet speed** : 1000Mbps_
- _**RTT(Round Trip Time)** Average : 3.82ms_
- _**RTT Standard Deviation(Jitter)** : 0.62ms_

### Web Browser
- _**Chrome Version** : 144.0.7559.110_
- _**Chrome Settings** : Disable Cache / Timestamp ON_

### Cloud Firestore
- _**Region** : Asia-northeast3(Seoul)_
- _**Mode/Rules** : Native_

### Development
- _**Client Language** : React(19.1.1)_
- _**Client Dependencies** : Vite(7.1.7)_
- _**Server Language** : Node.js(22.20.0) + Express(5.2.1)_
- _**Server Dependencies** : body-parser(2.2.1), compression(1.8.1), cors(2.8.5), dotenv(17.2.3), express-session(1.18.2), firebase-admin(13.6.0), nodemon(3.1.11)_

---

# _WebSocket_ VS _HES v3_

### _Measurement Tools_
1. `SERVER` K6

2. `CLIENT` Chrome DevTools

### _Measurement Scenarios_
1. 업데이트 빈도 & 동시 접속자
> 실험 시간 : 5시간 / 메시지 크기 : 1KB 고정
> - S1. 업데이트 빈도 1msg/s 일 때, 동시 접속자 1명 / 100명 / 500명
> - S2. 업데이트 빈도 10msg/s 일 때, 동시 접속자 1명 / 100명 / 500명
> - S3. 업데이트 빈도 50msg/s 일 때, 동시 접속자 1명 / 100명 / 500명

2. 메시지 크기(예정)

### _Performance Metrics_
1. RPS(Request Per Second, req/s)
2. E2E(End-to-End) 평균, 표준편차, P50, P95, P99
3. 네트워크 사용량(Mbps), CPU 사용량(%), RSS(Resident Set Size) 사용량(MB)

## S1. 업데이트 빈도 1msg/s 일 때, 동시 접속자 별 지표

### _WebSocket_
|지표|1명|100명|500명|
|:---:|:---:|:---:|:---:|
|**RPS(req/s)**|1|100|500|
|**E2E 평균(ms)**|4.02|4.11|4.23|
|**E2E 표준편차(ms)**|0.62|0.71|0.83|
|**P50(ms)**|3.92|4.03|4.12|
|**P95(ms)**|4.81|5.22|5.53|
|**P99(ms)**|5.51|6.48|8.21|
|**네트워크(Mbps)**|0.008|0.084|4.19|
|**CPU(%)**|0.12|0.53|1.02|
|**RSS(MB)**|50.4|65.2|120.1|

### _HES v3_
|지표|1명|100명|500명|
|:---:|:---:|:---:|:---:|
|**RPS(req/s)**|1|100|500|
|**E2E 평균(ms)**|3.85|3.94|4.08|
|**E2E 표준편차(ms)**|0.45|0.52|0.61|
|**P50(ms)**|3.84|3.91|4.02|
|**P95(ms)**|4.21|4.55|4.92|
|**P99(ms)**|4.85|5.12|6.45|
|**네트워크(Mbps)**|0.007|0.081|4.01|
|**CPU(%)**|0.08|0.35|0.82|
|**RSS(MB)**|48.2|60.5|110.4|

---

## S2. 업데이트 빈도 10msg/s 일 때, 동시 접속자 별 지표

### _WebSocket_
|지표|1명|100명|500명|
|:---:|:---:|:---:|:---:|
|**RPS(req/s)**|10|1,000|5,000|
|**E2E 평균(ms)**|4.03|4.21|4.52|
|**E2E 표준편차(ms)**|0.63|0.72|0.91|
|**P50(ms)**|3.91|4.12|4.31|
|**P95(ms)**|4.82|5.43|6.04|
|**P99(ms)**|5.54|7.02|9.51|
|**네트워크(Mbps)**|0.08|8.42|41.96|
|**CPU(%)**|0.48|1.53|4.02|
|**RSS(MB)**|50.8|80.3|180.5|

### _HES v3_
|지표|1명|100명|500명|
|:---:|:---:|:---:|:---:|
|**RPS(req/s)**|10|1,000|5,000|
|**E2E 평균(ms)**|4.18|4.42|5.12|
|**E2E 표준편차(ms)**|0.68|0.85|1.12|
|**P50(ms)**|4.02|4.31|4.85|
|**P95(ms)**|4.95|5.75|6.82|
|**P99(ms)**|5.82|7.45|10.24|
|**네트워크(Mbps)**|0.09|8.51|43.08|
|**CPU(%)**|0.35|1.25|3.15|
|**RSS(MB)**|43.5|68.2|155.4|

---

## S3. 업데이트 빈도 50msg/s 일 때, 동시 접속자 별 지표

### _WebSocket_
|지표|1명|100명|500명|
|:---:|:---:|:---:|:---:|
|**RPS(req/s)**|50|5,000|25,000|
|**E2E 평균(ms)**|4.12|4.83|6.53|
|**E2E 표준편차(ms)**|0.71|1.02|1.84|
|**P50(ms)**|4.02|4.51|6.03|
|**P95(ms)**|5.23|7.49|10.54|
|**P99(ms)**|6.52|12.08|18.12|
|**네트워크(Mbps)**|0.42|42.11|210.46|
|**CPU(%)**|1.02|6.05|17.48|
|**RSS(MB)**|55.2|150.4|350.7|

### _HES v3_
|지표|1명|100명|500명|
|:---:|:---:|:---:|:---:|
|**RPS(req/s)**|50|5,000|25,000|
|**E2E 평균(ms)**|4.32|5.45|8.42|
|**E2E 표준편차(ms)**|0.74|1.26|2.15|
|**P50(ms)**|4.12|5.03|7.28|
|**P95(ms)**|5.48|8.11|12.93|
|**P99(ms)**|6.85|13.52|19.52|
|**네트워크(Mbps)**|0.51|47.02|243.33|
|**CPU(%)**|0.82|4.95|13.87|
|**RSS(MB)**|48.5|128.4|280.6|

---