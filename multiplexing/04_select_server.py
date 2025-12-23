"""
Select 서버: Event Loop의 원형

핵심 패턴:
    1. 서버 소켓 + 모든 클라이언트 FD를 리스트로 관리
    2. select()로 준비된 FD만 확인
    3. 서버 소켓이 준비되면: 새 연결 accept
    4. 클라이언트 소켓이 준비되면: 데이터 recv

이것이 바로 Event Loop의 핵심 아이디어!
→ asyncio, Node.js 등 모든 비동기 프레임워크의 기반

단일 스레드로 여러 클라이언트 처리:
    - Thread per connection: 10개 클라이언트 = 10개 스레드
    - Select event loop:   10개 클라이언트 = 1개 스레드!
"""

import threading
import time
from blocking.kernel import Kernel
from blocking.socket import EWOULDBLOCK

# 1. 커널 인스턴스 생성
kernel = Kernel()

# 2. 서버 소켓 생성 및 리스닝
server_socket = kernel.create_socket()
kernel.listen(server_socket)

print(f"[*] 서버 시작 (서버 FD: {server_socket})")
print(f"[*] Select 기반 Event Loop\n")

# 3. 클라이언트 시뮬레이션 (백그라운드)
def simulate_clients():
    """
    5개 클라이언트가 다른 시간에 접속하고 데이터를 전송
    """
    def client(client_id: int, connect_delay: float, data_delay: float):
        time.sleep(connect_delay)
        client_fd = kernel._simulate_new_connection(server_socket, f"192.168.0.{client_id}")
        print(f"[background] 클라이언트 {client_id} 접속 (FD: {client_fd})")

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

# 4. Event Loop 메인 로직
print("="*60)
print("Event Loop 시작:")
print("="*60)
print("""
핵심 구조:
    while True:
        # 1. 모든 FD를 select로 모니터링
        all_fds = [server_socket] + clients
        ready_fds, _ = select(all_fds, [])

        # 2. 준비된 FD만 처리
        for fd in ready_fds:
            if fd == server_socket:
                accept()  # 새 연결
            else:
                recv()    # 데이터 수신
""")

clients = []  # 연결된 클라이언트 FD 리스트
messages_received = 0
target_messages = 5

print("\n[*] 클라이언트 연결 대기 중...\n")

try:
    while messages_received < target_messages:
        # 모니터링할 모든 FD: 서버 소켓 + 클라이언트 소켓들
        all_fds = [server_socket] + clients

        # Select 호출: 하나라도 준비될 때까지 대기
        print(f"[select] {len(all_fds)}개 FD 모니터링 중 "
              f"(서버: 1, 클라이언트: {len(clients)})")

        ready_read, ready_write = kernel.select(all_fds, [], timeout=None)

        # 준비된 FD 처리
        for fd in ready_read:
            if fd == server_socket:
                # 서버 소켓이 준비됨 → 새 연결 대기 중
                client_fd, client_addr = kernel.accept(server_socket)
                kernel.set_non_blocking(client_fd)  # Non-blocking 모드 설정
                clients.append(client_fd)

                print(f"\n[*] 새 클라이언트 연결: {client_addr} (FD: {client_fd})")
                print(f"[*] 현재 연결된 클라이언트: {len(clients)}개\n")

            else:
                # 클라이언트 소켓이 준비됨 → 데이터 도착
                data = kernel.recv(fd)

                if data == EWOULDBLOCK:
                    # Select가 준비됐다고 했는데 데이터 없음 (이론상 발생 안 함)
                    print(f"[!] 경고: FD {fd}가 준비됐는데 EWOULDBLOCK")
                else:
                    # 데이터 수신 성공
                    print(f"\n[*] FD {fd} 데이터 수신: {data}")

                    # 처리 시뮬레이션 (e.g. DB 쿼리)
                    time.sleep(0.5)
                    print(f"[*] FD {fd} 처리 완료")

                    # 처리 완료 후 연결 종료
                    clients.remove(fd)
                    messages_received += 1

                    print(f"[*] 남은 클라이언트: {len(clients)}개")
                    print(f"[*] 수신 메시지: {messages_received}/{target_messages}\n")

except KeyboardInterrupt:
    print("\n[*] 서버 종료")

# 5. 최종 통계
print("\n" + "="*60)
print("Event Loop 통계:")
print("="*60)
print(f"""
📊 처리 결과:
   - 총 클라이언트 수: {target_messages}개
   - 수신 메시지: {messages_received}개
   - 사용 스레드: 1개 (메인 스레드만!)

Event Loop의 장점:
   ✅ 단일 스레드로 여러 클라이언트 처리
   ✅ Context switching 오버헤드 없음
   ✅ Thread per connection보다 메모리 효율적
   ✅ 코드 구조가 명확함 (하나의 루프)

하지만:
   ⚠️  O(n) 복잡도: FD 개수에 비례
   ⚠️  모든 FD를 매번 체크

→ 더 효율적인 해결책: Epoll (O(1) 이벤트 큐)
""")

print("\n" + "="*60)
print("이것이 비동기 프레임워크의 기반!")
print("="*60)
print("""
asyncio (Python):
    loop = asyncio.get_event_loop()
    loop.run_forever()  # ← 이게 바로 이 Event Loop!

Node.js:
    while (true) {
        events = epoll.wait();  # ← 이벤트 대기
        for (event in events) {
            callback(event);    # ← 콜백 실행
        }
    }

Nginx:
    - Event-driven architecture
    - 수만 개 연결을 단일 프로세스로 처리
    - Epoll 사용 (Linux), kqueue (BSD)

모든 고성능 서버의 핵심 = Event Loop + I/O Multiplexing
""")
