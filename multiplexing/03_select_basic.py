"""
Select 기본 예제: Busy Polling을 Select로 개선

이전 방식의 문제 (nonblocking_simulate.py):
    while True:
        data = recv(fd)
        if data == EWOULDBLOCK:
            time.sleep(0.5)  # CPU 낭비 또는 응답 지연
            continue
        # 데이터 처리

Select의 해결책:
    ready_fds, _ = select([fd1, fd2, fd3], [], timeout=None)
    for fd in ready_fds:
        data = recv(fd)  # 확실히 데이터 있음!
        # 데이터 처리

핵심 개선:
    - "데이터 왔어?" 반복 질문 → "하나라도 오면 알려줘" 한 번만
    - CPU 낭비 없음 (커널이 효율적으로 대기)
    - 응답 지연 없음 (준비되면 즉시 알림)
"""

import threading
import time
from blocking.kernel import Kernel
from blocking.socket import EWOULDBLOCK

# 1. 커널 인스턴스 생성
kernel = Kernel()

# 2. 3개의 소켓 생성
print("[*] 3개의 소켓 생성 중...")
fd1 = kernel.create_socket()
fd2 = kernel.create_socket()
fd3 = kernel.create_socket()

# Non-blocking 모드로 설정 (select와 함께 사용 권장)
kernel.set_non_blocking(fd1)
kernel.set_non_blocking(fd2)
kernel.set_non_blocking(fd3)

print(f"[*] 소켓 생성 완료: FD {fd1}, {fd2}, {fd3}")

# 3. 데이터 도착 시뮬레이션 (백그라운드 스레드)
def simulate_data_arrival():
    """
    실제 환경에서는 네트워크 카드가 패킷을 받아서
    인터럽트를 발생시키는 과정
    """
    print("\n[background] 데이터 도착 시뮬레이션 시작...")

    # FD1: 1초 후 데이터 도착
    time.sleep(1)
    kernel.handle_interrupt(fd1, b"Data from FD1")
    print(f"[background] FD {fd1}에 데이터 도착!")

    # FD3: 2초 후 데이터 도착
    time.sleep(1)
    kernel.handle_interrupt(fd3, b"Data from FD3")
    print(f"[background] FD {fd3}에 데이터 도착!")

    # FD2: 3초 후 데이터 도착
    time.sleep(1)
    kernel.handle_interrupt(fd2, b"Data from FD2")
    print(f"[background] FD {fd2}에 데이터 도착!\n")

threading.Thread(target=simulate_data_arrival, daemon=True).start()

# 4. Select를 사용한 데이터 수신
print("\n" + "="*60)
print("Before (Busy Polling) 방식:")
print("="*60)
print("""
while True:
    data = recv(fd1)
    if data == EWOULDBLOCK:
        time.sleep(0.5)  # 0.5초마다 체크 → 비효율!
        continue
    # 데이터 처리

문제점:
    - FD가 3개면 3개 모두 반복 체크
    - sleep(0.5) → 최악 0.5초 지연
    - sleep(0.01) → CPU 낭비 (1초에 100번 체크)
""")

print("\n" + "="*60)
print("After (Select) 방식:")
print("="*60)

# Select로 3개 FD를 동시에 모니터링
all_fds = [fd1, fd2, fd3]
received_count = 0

print(f"\n[*] select()로 {len(all_fds)}개 FD 모니터링 시작...")
print(f"[*] 하나라도 준비되면 즉시 알림받기\n")

start_time = time.time()

while received_count < 3:
    # Select 호출: 하나라도 준비될 때까지 대기
    print(f"[select] {len(all_fds)}개 FD 확인 중... (Blocking)")
    ready_read, ready_write = kernel.select(all_fds, [], timeout=None)

    # 준비된 FD만 처리
    for fd in ready_read:
        data = kernel.recv(fd)

        if data == EWOULDBLOCK:
            # 이론상 일어나면 안 됨 (select가 준비됐다고 보장)
            print(f"[!] 경고: select가 준비됐다고 했는데 EWOULDBLOCK!")
        else:
            elapsed = time.time() - start_time
            print(f"[*] FD {fd} 데이터 수신: {data} (경과 시간: {elapsed:.2f}초)")
            received_count += 1

print("\n" + "="*60)
print("Select의 장점:")
print("="*60)
print("""
✅ 3개 FD를 한 번의 시스템 콜로 모니터링
✅ CPU 낭비 없음 (커널이 효율적으로 대기)
✅ 응답 지연 없음 (준비되면 즉시 깨어남)
✅ Blocking의 효율 + Non-blocking의 유연성

하지만:
⚠️  여전히 O(n) 복잡도 (모든 FD 체크)
⚠️  FD_SETSIZE 제한 (보통 1024개)

→ 더 나은 해결책: epoll (O(1) 이벤트 큐)
""")

total_time = time.time() - start_time
print(f"\n[*] 전체 소요 시간: {total_time:.2f}초")
print(f"[*] 3개 데이터 모두 수신 완료!")
