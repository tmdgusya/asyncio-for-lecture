"""
Select vs Epoll 성능 비교: O(n) vs O(1) 구체적 증명

시나리오:
    - 1000개 FD 생성
    - 10개만 데이터 있음 (1% 준비율)

Select:
    - 1000개 FD 모두 체크 (O(n))
    - 준비 안 된 990개도 확인해야 함

Epoll:
    - Ready queue에서 10개만 읽기 (O(1))
    - 준비된 FD만 리턴

결과 예상:
    - FD 개수가 많을수록 Epoll이 압도적으로 유리
    - Select는 선형 증가, Epoll는 상수 시간
"""

import time
from blocking.kernel import Kernel
from blocking.socket import EWOULDBLOCK
from multiplexing.epoll_simulator import EpollSimulator, EPOLLIN

print("="*60)
print("Select vs Epoll 성능 비교")
print("="*60)

# 테스트 파라미터
TOTAL_FDS = 1000      # 총 FD 개수
READY_FDS = 10        # 준비된 FD 개수 (1%)

print(f"""
테스트 시나리오:
    - 총 FD 개수: {TOTAL_FDS}개
    - 준비된 FD: {READY_FDS}개 ({READY_FDS/TOTAL_FDS*100:.1f}%)
    - 대기 중인 FD: {TOTAL_FDS - READY_FDS}개

현실적인 상황 시뮬레이션:
    → 대부분의 FD는 idle 상태
    → Select는 idle FD도 모두 체크해야 함
    → Epoll은 준비된 FD만 리턴
""")

# ========================================
# 1. Select 성능 측정
# ========================================

print("\n" + "="*60)
print("1. Select 성능 측정 (O(n))")
print("="*60)

kernel_select = Kernel()
select_fds = []

# 1000개 FD 생성
print(f"[select] {TOTAL_FDS}개 FD 생성 중...")
for i in range(TOTAL_FDS):
    fd = kernel_select.create_socket()
    kernel_select.set_non_blocking(fd)
    select_fds.append(fd)

# 10개만 데이터 있음
print(f"[select] {READY_FDS}개 FD에 데이터 추가...")
for i in range(READY_FDS):
    kernel_select.handle_interrupt(select_fds[i], f"Data {i}".encode())

# Select 호출 및 시간 측정
print(f"\n[select] select() 호출 - {TOTAL_FDS}개 FD 체크 시작...")
select_start = time.time()

ready_read, _ = kernel_select.select(select_fds, [], timeout=0)

select_time = time.time() - select_start

print(f"\n[select] 결과:")
print(f"   - 소요 시간: {select_time*1000:.2f}ms")
print(f"   - 체크한 FD: {TOTAL_FDS}개 (O(n))")
print(f"   - 준비된 FD: {len(ready_read)}개")
print(f"   - 낭비한 체크: {TOTAL_FDS - len(ready_read)}개 ({(TOTAL_FDS - len(ready_read))/TOTAL_FDS*100:.1f}%)")

# ========================================
# 2. Epoll 성능 측정
# ========================================

print("\n" + "="*60)
print("2. Epoll 성능 측정 (O(1))")
print("="*60)

kernel_epoll = Kernel()
epoll = EpollSimulator(kernel_epoll)
epoll_fds = []

# 1000개 FD 생성 및 epoll에 등록
print(f"[epoll] {TOTAL_FDS}개 FD 생성 및 등록 중...")
epoll_register_start = time.time()
for i in range(TOTAL_FDS):
    fd = kernel_epoll.create_socket()
    kernel_epoll.set_non_blocking(fd)
    epoll.register(fd, EPOLLIN)
    epoll_fds.append(fd)
epoll_register_time = time.time() - epoll_register_start

# 10개만 데이터 있음
print(f"[epoll] {READY_FDS}개 FD에 데이터 추가...")
for i in range(READY_FDS):
    kernel_epoll.handle_interrupt(epoll_fds[i], f"Data {i}".encode())

# Epoll wait 호출 및 시간 측정
print(f"\n[epoll] epoll_wait() 호출 - ready queue에서 읽기...")
epoll_start = time.time()

events = epoll.wait(maxevents=100, timeout=0)

epoll_time = time.time() - epoll_start

print(f"\n[epoll] 결과:")
print(f"   - 소요 시간: {epoll_time*1000:.2f}ms")
print(f"   - 체크한 FD: 0개 (큐에서 읽기만 - O(1))")
print(f"   - 준비된 이벤트: {len(events)}개")
print(f"   - 등록 시간: {epoll_register_time*1000:.2f}ms (한 번만)")

# ========================================
# 3. 비교 분석
# ========================================

print("\n" + "="*60)
print("3. 성능 비교 분석")
print("="*60)

speedup = select_time / epoll_time if epoll_time > 0 else float('inf')

print(f"""
⏱️  실행 시간 비교:
   Select:  {select_time*1000:.2f}ms  (O(n) 폴링)
   Epoll:   {epoll_time*1000:.2f}ms  (O(1) 큐 읽기)

   성능 향상: {speedup:.1f}x 빠름!

🔍 체크 횟수 비교:
   Select:  {TOTAL_FDS}번 체크  (준비 안 된 것도 모두 확인)
   Epoll:   0번 체크  (ready queue에서 읽기만)

📊 효율성 비교:
   Select:  {len(ready_read)}/{TOTAL_FDS} = {len(ready_read)/TOTAL_FDS*100:.1f}% 효율
   Epoll:   {len(events)}/{len(events)} = 100% 효율
""")

# ========================================
# 4. 확장성 분석
# ========================================

print("\n" + "="*60)
print("4. 확장성 분석 (이론적 계산)")
print("="*60)

test_cases = [
    (100, 10),
    (1000, 10),
    (10000, 10),
    (100000, 10)
]

print("""
FD 개수 증가에 따른 이론적 성능:
(준비된 FD는 10개로 고정)

| FD 개수 | Select 체크 | Epoll 체크 | 비율 |
|---------|------------|------------|------|""")

for total, ready in test_cases:
    select_checks = total
    epoll_checks = 0  # 큐에서 읽기만
    ratio = total / ready if ready > 0 else total
    print(f"| {total:7d} | {select_checks:10d} | {epoll_checks:10d} | {ratio:4.0f}x |")

print("""
결론:
   - FD 개수가 많을수록 Epoll이 압도적으로 유리
   - Select는 O(n) → FD 증가에 비례하여 느려짐
   - Epoll는 O(1) → FD 개수와 무관하게 일정

실제 서버 시나리오:
   - 동시 연결: 10,000개
   - 활성 연결: 100개 (1%)

   Select: 10,000번 체크 (99%는 낭비)
   Epoll:  100개만 리턴 (100% 효율)

   → Epoll이 100배 효율적!
""")

# ========================================
# 5. 실전 적용
# ========================================

print("\n" + "="*60)
print("5. 실전에서의 선택 기준")
print("="*60)
print("""
Select를 사용하는 경우:
   ✅ 이식성이 중요 (POSIX 표준)
   ✅ FD 개수가 적음 (< 100개)
   ✅ 간단한 프로토타입

Epoll를 사용하는 경우:
   ✅ 고성능이 필요 (C10K+)
   ✅ FD 개수가 많음 (> 1000개)
   ✅ Linux 서버 (epoll)
   ✅ Production 환경

BSD/macOS:
   → kqueue 사용 (epoll과 유사)

Windows:
   → IOCP (I/O Completion Ports)

Cross-platform:
   → libuv (Node.js)
   → asyncio.SelectorEventLoop (Python)
   → tokio (Rust)

   → 자동으로 최적의 방법 선택!
""")

print("\n" + "="*60)
print("테스트 완료!")
print("="*60)
print(f"""
이 시뮬레이션으로 증명한 것:
   1. Select는 O(n) - 모든 FD 체크
   2. Epoll는 O(1) - 준비된 것만
   3. FD가 많을수록 차이가 극대화
   4. 고성능 서버는 Epoll 필수!

다음 단계:
   → Event Loop + Epoll = 비동기 프레임워크
   → async/await로 동기식처럼 작성
   → asyncio, Node.js의 기반 이해 완료!
""")
