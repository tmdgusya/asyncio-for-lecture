"""
Epoll 기본 예제: Event-driven I/O의 핵심 - 콜백

Select와의 차이:
    Select: "모든 FD를 확인해서 준비된 것 찾기" (능동적 폴링 - O(n))
    Epoll:  "준비되면 알아서 알려줌" (수동적 이벤트 수신 - O(1))

핵심 아이디어:
    1. register()로 관심 FD 등록
    2. 커널의 wait_queue에 콜백 등록
    3. 인터럽트 발생 → 콜백 자동 호출 → ready_events 큐에 추가
    4. wait()는 큐에서 읽기만 함 (체크 불필요!)

실제 사용:
    epoll = EpollSimulator(kernel)
    epoll.register(fd1, EPOLLIN)
    epoll.register(fd2, EPOLLIN)

    events = epoll.wait()  # O(1) - 큐에서 읽기만!
    for event in events:
        data = recv(event.fd)
"""

import threading
import time
from blocking.kernel import Kernel
from blocking.socket import EWOULDBLOCK
from multiplexing.epoll_simulator import (
    EpollSimulator,
    EPOLLIN,
    EPOLLOUT,
    EpollEvent
)

# 1. 커널 인스턴스 생성
kernel = Kernel()

# 2. Epoll 인스턴스 생성
print("[*] Epoll 인스턴스 생성 (epoll_create1)")
epoll = EpollSimulator(kernel)

# 3. 3개의 소켓 생성 및 등록
print("\n[*] 3개의 소켓 생성 및 epoll에 등록 중...")
fd1 = kernel.create_socket()
fd2 = kernel.create_socket()
fd3 = kernel.create_socket()

# Non-blocking 모드 설정 (epoll과 함께 사용 권장)
kernel.set_non_blocking(fd1)
kernel.set_non_blocking(fd2)
kernel.set_non_blocking(fd3)

# Epoll에 등록 (EPOLLIN: 읽기 이벤트)
epoll.register(fd1, EPOLLIN)
epoll.register(fd2, EPOLLIN)
epoll.register(fd3, EPOLLIN)

print(f"[*] FD {fd1}, {fd2}, {fd3} 등록 완료\n")

# 4. 데이터 도착 시뮬레이션 (백그라운드 스레드)
def simulate_data_arrival():
    """
    네트워크 카드가 패킷을 받아서 인터럽트 발생
    → handle_interrupt() 호출
    → epoll 콜백 자동 실행
    → ready_events 큐에 이벤트 추가
    """
    print("\n[background] 데이터 도착 시뮬레이션 시작...\n")

    # FD1: 1초 후 데이터 도착
    time.sleep(1)
    print(f"[background] FD {fd1}에 인터럽트 발생!")
    kernel.handle_interrupt(fd1, b"Data from FD1")

    # FD3: 2초 후 데이터 도착
    time.sleep(1)
    print(f"[background] FD {fd3}에 인터럽트 발생!")
    kernel.handle_interrupt(fd3, b"Data from FD3")

    # FD2: 3초 후 데이터 도착
    time.sleep(1)
    print(f"[background] FD {fd2}에 인터럽트 발생!")
    kernel.handle_interrupt(fd2, b"Data from FD2")

threading.Thread(target=simulate_data_arrival, daemon=True).start()

# 5. Epoll을 사용한 이벤트 수신
print("\n" + "="*60)
print("Epoll Event-driven 방식:")
print("="*60)

received_count = 0
start_time = time.time()

while received_count < 3:
    print(f"\n[epoll] epoll_wait() 호출 - 이벤트 대기 중...")

    # Epoll wait: 준비된 이벤트가 있으면 즉시 리턴
    events = epoll.wait(maxevents=10, timeout=None)

    print(f"[epoll] {len(events)}개 이벤트 발생!")

    # 이벤트 처리
    for event in events:
        fd = event.fd
        event_mask = event.events

        print(f"\n[*] 이벤트: FD {fd}, 마스크 {event_mask}")

        if event_mask & EPOLLIN:
            # 읽기 준비됨
            data = kernel.recv(fd)

            if data == EWOULDBLOCK:
                print(f"[!] 경고: epoll이 알려줬는데 EWOULDBLOCK!")
            else:
                elapsed = time.time() - start_time
                print(f"[*] FD {fd} 데이터 수신: {data}")
                print(f"[*] 경과 시간: {elapsed:.2f}초")
                received_count += 1

# 6. 통계 출력
print("\n" + "="*60)
print("Epoll 통계:")
print("="*60)

stats = epoll.get_stats()
print(f"""
📊 성능 메트릭:
   - wait() 호출 횟수: {stats['total_waits']}
   - 리턴된 이벤트 수: {stats['total_events_returned']}
   - 콜백 호출 횟수: {stats['callback_invocations']}
   - FD 등록 횟수: {stats['register_count']}

핵심 포인트:
   ✅ 콜백 자동 호출: 인터럽트 → 콜백 → ready_events 큐
   ✅ O(1) 조회: wait()는 큐에서 읽기만 함
   ✅ FD 체크 불필요: Select처럼 모든 FD 순회 안 함
""")

print("\n" + "="*60)
print("Select vs Epoll 비교:")
print("="*60)
print("""
| 특징 | Select | Epoll |
|------|--------|-------|
| 준비 확인 | O(n) 폴링 | O(1) 큐 읽기 |
| FD 전달 | 매번 전체 리스트 | 등록 후 유지 |
| 확장성 | 1024개 제한 | 제한 없음 |
| 구현 | POSIX 표준 | Linux 전용 |

Select 동작:
    1. select([fd1, fd2, ..., fd1000], ...)
    2. 커널이 1000개 모두 체크 (O(n))
    3. 준비된 것만 리턴

Epoll 동작:
    1. register(fd1, EPOLLIN)  # 한 번만
    2. 인터럽트 발생 → 콜백 자동 호출
    3. wait() → ready_events에서 읽기 (O(1))

→ FD 개수가 많을수록 Epoll이 압도적으로 유리!
""")

total_time = time.time() - start_time
print(f"\n[*] 전체 소요 시간: {total_time:.2f}초")
print(f"[*] 3개 데이터 모두 수신 완료!")
