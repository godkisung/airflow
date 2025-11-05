🚀 데이터 파이프라인 연습용 가짜 데이터 50가지
1. 🌐 웹/앱 서버 로그 (10가지)
    가장 기본이 되는 데이터입니다. NGINX, Apache 로그 형식을 모방하거나 JSON 형식으로 만들 수 있습니다.

    웹 서버 액세스 로그: (IP, timestamp, HTTP 메서드, 요청 URL, 상태 코드, User-Agent)

    애플리케이션 오류 로그: (Timestamp, 로그 레벨[ERROR/WARN], 서비스명, 함수명, 오류 메시지)

    사용자 로그인 시도: (Timestamp, 이메일, 시도 결과[success/fail], IP, 실패 이유)

    API 요청 로그: (API 키, 엔드포인트, 요청 시간(ms), HTTP 상태 코드, 요청/응답 크기)

    페이지 뷰 이벤트: (User ID, 세션 ID, 페이지 URL, 머문 시간(sec), 이전 페이지)

    클릭스트림 이벤트: (User ID, 세션 ID, 클릭한 요소 ID, 페이지 URL, timestamp)

    검색 쿼리 로그: (User ID, 검색어, 검색 결과 수, timestamp)

    세션 시작/종료 로그: (세션 ID, User ID, 시작 시간, 종료 시간, 사용 기기)

    A/B 테스트 노출: (User ID, 테스트명, 노출된 그룹[A/B], timestamp)

    파일 다운로드 로그: (User ID, 파일명, 파일 크기, IP, timestamp)

2. 🛒 E-commerce (10가지)
쇼핑몰에서 발생하는 다양한 이벤트를 시뮬레이션합니다.

    상품 조회: (User ID, 상품 ID, 카테고리 ID, timestamp)

    장바구니 추가/제거: (User ID, 상품 ID, 수량, 행동[add/remove], timestamp)

    주문 생성: (주문 ID, User ID, 총 금액, 결제 수단, timestamp)

    주문 상세: (주문 ID, 상품 ID, 수량, 개당 가격) - 주문 생성 시 함께 생성

    결제 시도: (거래 ID, 주문 ID, 금액, 상태[success/failed/pending], timestamp)

    배송 상태 변경: (주문 ID, 이전 상태, 새 상태[결제완료/배송중/배송완료], timestamp)

    상품 리뷰 작성: (리뷰 ID, User ID, 상품 ID, 별점[1-5], 텍스트 내용, timestamp)

    쿠폰 사용: (User ID, 주문 ID, 쿠폰 코드, 할인 금액)

    사용자 회원가입: (User ID, 이메일, 가입일, 추천인 코드, 주소)

    인벤토리(재고) 변동: (상품 ID, 창고 ID, 변동 수량[+10, -1], timestamp)

3. 💸 금융/핀테크 (10가지)
    거래, 주식, 사기 탐지 등 민감한 데이터를 모방합니다. (개인정보는 꼭 가짜로 만드세요)

    은행 이체: (거래 ID, 출금 계좌, 입금 계좌, 금액, 통화[KRW/USD], timestamp)

    신용카드 승인: (거래 ID, 카드(해시), 가맹점명, 가맹점 카테고리, 금액, 승인 여부)

    ATM 입/출금: (ATM ID, 카드(해시), 거래 유형[입금/출금], 금액, timestamp)

    주식 주문: (주문 ID, User ID, 종목 코드, 주문 유형[buy/sell], 수량, 가격, timestamp) 2Z. 주식 체결: (체결 ID, 매수 주문 ID, 매도 주문 ID, 체결 수량, 체결 가격, timestamp)

    대출 신청: (신청 ID, User ID, 대출 상품, 요청 금액, 신청 상태[pending/approved/rejected])

    사기 탐지 이벤트: (Alert ID, 거래 ID, 의심 사유[룰 ID], 위험 점수, timestamp)

    암호화폐 전송: (Tx 해시, 보내는 주소, 받는 주소, 코인[BTC/ETH], 수량)

    계좌 잔고 스냅샷: (계좌 ID, 기준 시간, 잔고) - 주기적으로 생성

    고객 불만(VOC) 접수: (접수 ID, User ID, 채널[app/web/call], 불만 유형, 내용)

    4. 🏭 IoT / 센서 데이터 (5가지)
    빠른 속도로 대량 발생하는 시계열(Time-series) 데이터입니다.

    온도/습도 센서: (디바이스 ID, 위치, timestamp, 온도, 습도)

    스마트 공장 설비: (설비 ID, timestamp, 진동(x,y,z), 압력, 생산 카운트)

    GPS 위치 (차량 관제): (차량 ID, timestamp, 위도, 경도, 속도, 방향)

    전력 사용량: (스마트 미터 ID, timestamp, 현재 사용량(kW), 누적 사용량(kWh))

    디바이스 상태 (Heartbeat): (디바이스 ID, timestamp, 상태[online/offline], 펌웨어 버전)

5. 🎮 기타 서비스 (15가지)
    게임, 소셜 미디어, 물류 등 다양한 도메인의 데이터입니다.

    게임 접속 로그: (User ID, 서버 ID, 접속 시간, 접속 IP)

    게임 매치 결과: (매치 ID, 게임 모드, 플레이어 목록, 승자, 매치 시간(sec))

    게임 내 재화 변동: (User ID, 재화 종류[골드/크리스탈], 변동량, 변동 사유, timestamp)

    소셜 미디어 포스트: (포스트 ID, User ID, 텍스트 내용, 미디어 URL, timestamp)

    소셜 미디어 '좋아요': (User ID, 포스트 ID, timestamp)

    음악 스트리밍 시작: (User ID, 곡 ID, 아티스트 ID, 플랫폼[PC/Mobile], timestamp)

    영상 시청 기록: (User ID, 영상 ID, 시청 시작 지점(초), 시청 종료 지점(초), timestamp)

    차량 호출 (T맵/카카오택시): (호출 ID, User ID, 출발지(위도/경도), 도착지(위도/경도), 호출 시간)

    배달 주문 (배민/요기요): (주문 ID, User ID, 식당 ID, 배달 주소, 주문 상태[접수/조리중/배달중/완료])

    물류 택배 추적: (운송장 번호, 스캔 시간, 스캔 위치[허브], 상태[집화/간선상차/배달중])

    호텔 예약: (예약 ID, User ID, 호텔 ID, 체크인 날짜, 체크아웃 날짜, 가격)

    피트니스 앱 활동: (User ID, 활동 유형[달리기/사이클], 시작 시간, 종료 시간, 소모 칼로리, 거리)

    날씨 API 호출 로그: (API 키, 요청 도시, timestamp, 응답 성공 여부)

    푸시 알림 발송 로그: (메시지 ID, User ID, 발송 시간, 클릭 여부[true/false])

    교육 플랫폼 강의 수강: (User ID, 강의 ID, 영상 재생 시간, 완료 여부, timestamp)