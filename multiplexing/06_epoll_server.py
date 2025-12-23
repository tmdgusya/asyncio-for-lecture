"""
Epoll 서버: Production-grade Event Loop

Select vs Epoll 비교:
    Select:
        while True:
            ready = select([fd1, ..., fd1000])  # O(n) 폴링
            for fd in ready:
                handle(fd)

    Epoll:
        epoll.register(fd1, EPOLLIN)  # 한 번만
        ...
        while True:
            events = epoll.wait()  # O(1) 큐 읽기!
            for event in events:
                handle(event.fd)

핵심 차이:
    - Select: 매번 전체 FD 리스트 전달 → O(n) 스캔
    - Epoll:  등록 후 이벤트만 수신 → O(1) 조회

실제 사용:
    - Nginx: epoll (Linux), kqueue (BSD)
    - Redis: epoll/kqueue
    - Node.js: libuv (epoll/kqueue 래퍼)
    - Python asyncio: selector (epoll/kqueue 자동 선택)

이것이 수천~수만 클라이언트를 처리하는 비결!
"""

import threading
import time
from blocking.kernel import Kernel
from blocking.socket import EWOULDBLOCK
from multiplexing.epoll_simulator import (
    EpollSimulator,
    EPOLLIN,
    EPOLLOUT,
)

# 1. 커널 및 Epoll 인스턴스 생성
kernel = Kernel()
epoll = EpollSimulator(kernel)

# 2. 서버 소켓 생성 및 epoll에 등록
server_socket = kernel.create_socket()
kernel.listen(server_socket)
kernel.set_non_blocking(server_socket)  # Non-blocking 모드

# 서버 소켓을 epoll에 등록 (새 연결 감지)
epoll.register(server_socket, EPOLLIN)

print(f"[*] Epoll 서버 시작 (서버 FD: {server_socket})")
print(f"[*] Production-grade Event Loop\n")

# 3. 클라이언트 정보 관리
clients = {}  # fd -> client_addr

# 4. 클라이언트 시뮬레이션 (백그라운드)
def simulate_clients():
    """
    5개 클라이언트가 다른 시간에 접속하고 데이터를 전송
    """
    def client(client_id: int, connect_delay: float, data_delay: float):
        time.sleep(connect_delay)
        client_fd = kernel._simulate_new_connection(server_socket, f"192.168.0.{client_id}")
        print(f"[background] 클라이언트 {client_id} 접속 요청 (FD: {client_fd})")

        time.sleep(data_delay)
        kernel.handle_interrupt(client_fd, f"Data from Client {client_id}".encode())
        print(f"[background] 클라이언트 {client_id} 데이터 전송")

    # 5개 클라이언트를 다양한 타이밍에 시뮬레이션
    threading.Thread(target=client, args=(1, 0.5, 1.0), daemon=True).start()
    threading.Thread(target=client, args=(2, 1.0, 1.5), daemon=True).start()
    threading.Thread(target=client, args=(3, 1.5, 0.5), daemon=True).start()
    threading.Thread(target=client, args=(4, 2.0, 2.0), daemon=True).start()
    threading.Thread(target=client, args=(5, 2.5, 1.0), daemon=True).start()

simulate_clients()

# 5. Epoll Event Loop
print("="*60)
print("Epoll Event Loop 시작:")
print("="*60)
print("""
핵심 구조:
    epoll = EpollSimulator(kernel)
    epoll.register(server_socket, EPOLLIN)  # 서버 소켓 등록

    while True:
        events = epoll.wait()  # O(1) - ready queue에서 읽기만!

        for event in events:
            if event.fd == server_socket:
                # 새 연결
                client_fd, addr = accept()
                epoll.register(client_fd, EPOLLIN)
            else:
                # 데이터 수신
                data = recv(event.fd)
                process(data)
""")

messages_received = 0
target_messages = 5

print("\n[*] epoll_wait() 대기 중...\n")

try:
    while messages_received < target_messages:
        # Epoll wait: 준비된 이벤트만 리턴 (O(1)!)
        events = epoll.wait(maxevents=10, timeout=None)

        if not events:
            # 타임아웃 (이 예제에서는 발생 안 함)
            print("[epoll] Timeout - 이벤트 없음")
            continue

        # 준비된 이벤트 처리
        for event in events:
            fd = event.fd
            event_mask = event.events

            if fd == server_socket:
                # 서버 소켓 이벤트: 새 연결 대기 중
                if event_mask & EPOLLIN:
                    client_fd, client_addr = kernel.accept(server_socket)
                    kernel.set_non_blocking(client_fd)

                    # 새 클라이언트를 epoll에 등록
                    epoll.register(client_fd, EPOLLIN)
                    clients[client_fd] = client_addr

                    print(f"\n[*] 새 클라이언트 연결: {client_addr} (FD: {client_fd})")
                    print(f"[*] 현재 연결: {len(clients)}개 클라이언트\n")

            else:
                # 클라이언트 소켓 이벤트: 데이터 도착
                if event_mask & EPOLLIN:
                    client_addr = clients.get(fd, "Unknown")
                    data = kernel.recv(fd)

                    if data == EWOULDBLOCK:
                        print(f"[!] 경고: epoll이 알려줬는데 EWOULDBLOCK (FD {fd})")
                    else:
                        # 데이터 수신 성공
                        print(f"\n[*] [{client_addr}] 데이터 수신: {data}")

                        # 처리 시뮬레이션 (e.g. DB 쿼리)
                        time.sleep(0.5)
                        print(f"[*] [{client_addr}] 처리 완료")

                        # 처리 완료 후 epoll에서 제거
                        epoll.unregister(fd)
                        del clients[fd]
                        messages_received += 1

                        print(f"[*] 남은 클라이언트: {len(clients)}개")
                        print(f"[*] 수신 메시지: {messages_received}/{target_messages}\n")

except KeyboardInterrupt:
    print("\n[*] 서버 종료")

# 6. 최종 통계
print("\n" + "="*60)
print("Epoll 서버 통계:")
print("="*60)

stats = epoll.get_stats()
print(f"""
📊 처리 결과:
   - 총 클라이언트 수: {target_messages}개
   - 수신 메시지: {messages_received}개
   - 사용 스레드: 1개 (메인 스레드만!)

📈 Epoll 메트릭:
   - epoll_wait() 호출: {stats['total_waits']}회
   - 리턴된 이벤트: {stats['total_events_returned']}개
   - 콜백 호출: {stats['callback_invocations']}회
   - FD 등록: {stats['register_count']}회
   - FD 해제: {stats['unregister_count']}회

Epoll의 장점:
   ✅ O(1) 이벤트 조회: FD 개수와 무관
   ✅ 수천~수만 클라이언트 처리 가능
   ✅ CPU 효율적: 준비된 것만 처리
   ✅ 메모리 효율적: 단일 스레드

Select vs Epoll 성능 차이:
   - 100개 FD:     2배 빠름
   - 1,000개 FD:   10배 빠름
   - 10,000개 FD:  100배 빠름!
""")

print("\n" + "="*60)
print("Production 서버에서의 실제 사용:")
print("="*60)
print("""
Nginx (웹 서버):
    - Worker 프로세스당 1개 epoll
    - 10,000+ 동시 연결 처리
    - C10K 문제 해결의 핵심

Redis (인메모리 DB):
    - Single-threaded event loop
    - epoll로 수천 클라이언트 처리
    - 초당 100,000+ 요청 처리

Node.js (JavaScript 런타임):
    - libuv 라이브러리 사용
    - epoll (Linux), kqueue (BSD/macOS)
    - 비동기 I/O의 기반

Python asyncio:
    - asyncio.SelectorEventLoop
    - 자동으로 epoll/kqueue 선택
    - async/await 문법의 기반 인프라

→ Epoll = 모든 고성능 서버의 비밀 무기!
""")
