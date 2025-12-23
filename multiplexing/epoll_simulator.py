
from typing import Dict, List
from dataclasses import dataclass
import time

from blocking.kernel import Kernel
from blocking.socket import EVENT

# Epoll event flags (리눅스 epoll과 동일)
EPOLLIN = 1   # 읽기 가능 (0x001)
EPOLLOUT = 4  # 쓰기 가능 (0x004)
EPOLLPRI = 2  # Urgent data (0x002)
EPOLLERR = 8  # 에러 (0x008)
EPOLLHUP = 16 # Hang up (0x010)
EPOLLET = 0x80000000  # Edge-triggered mode

# epoll_ctl 연산
EPOLL_CTL_ADD = 1  # FD 추가
EPOLL_CTL_MOD = 2  # FD 수정
EPOLL_CTL_DEL = 3  # FD 삭제


@dataclass
class EpollEvent:
  """
  Linux epoll_event 구조체 시뮬레이션

  C 언어 대응:
      struct epoll_event {
          uint32_t events;      // EPOLLIN | EPOLLOUT | ...
          epoll_data_t data;    // User data (보통 fd)
      };
  """
  fd: int
  events: int  # 비트마스크: EPOLLIN | EPOLLOUT | EPOLLERR | ...


class EpollSimulator:
  """
  Linux epoll 시스템 콜 시뮬레이션

  epoll은 대규모 FD 모니터링에 최적화된 I/O multiplexing 메커니즘
  select와 달리 O(1) 시간에 준비된 FD를 확인할 수 있음

  C 언어 대응:
      int epoll_fd = epoll_create1(0);

      struct epoll_event ev;
      ev.events = EPOLLIN;
      ev.data.fd = fd;
      epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);

      struct epoll_event events[MAX_EVENTS];
      int n = epoll_wait(epoll_fd, events, MAX_EVENTS, timeout);

  핵심 차이점:
      select: 매번 전체 FD 리스트를 커널에 전달 → O(n) 스캔
      epoll:  관심 FD를 미리 등록 → 준비된 것만 리턴 → O(1) 조회

  동작 원리:
      1. register()로 FD 등록
      2. 커널의 wait_queue에 콜백 등록
      3. handle_interrupt() 호출 시 콜백이 자동으로 ready_events에 추가
      4. wait()는 ready_events 큐에서 읽기만 함 (O(1)!)
  """

  def __init__(self, kernel: Kernel):
    self.kernel = kernel

    # 등록된 FD와 관심 이벤트
    # fd -> events mask (EPOLLIN | EPOLLOUT | ...)
    self.registered_fds: Dict[int, int] = {}

    # 준비된 이벤트 큐
    # handle_interrupt() 콜백이 여기에 이벤트를 추가함
    self.ready_events: List[EpollEvent] = []

    # 교육용 메트릭
    self.stats = {
      "total_waits": 0,
      "total_events_returned": 0,
      "callback_invocations": 0,
      "register_count": 0,
      "unregister_count": 0,
    }

  def register(self, fd: int, events: int) -> None:
    """
    FD를 epoll 인스턴스에 등록하고 이벤트 모니터링 시작

    Args:
        fd: 파일 디스크립터
        events: 관심 이벤트 비트마스크 (EPOLLIN | EPOLLOUT | ...)

    C 언어 대응:
        struct epoll_event ev;
        ev.events = EPOLLIN | EPOLLOUT;
        ev.data.fd = fd;
        epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);

    핵심 아이디어:
        커널의 wait_queue에 콜백을 등록
        → 인터럽트 발생 시 자동으로 ready_events에 추가됨
        → wait()는 큐에서 읽기만 하면 됨 (O(1))
    """
    if fd in self.registered_fds:
      raise ValueError(f"FD {fd} already registered (use modify() instead)")

    self.registered_fds[fd] = events
    self.stats["register_count"] += 1

    # wait_queue에 콜백 등록 - 이게 epoll의 핵심!
    socket = self.kernel.sockets.get(fd)
    if not socket:
      raise ValueError(f"Invalid FD: {fd}")

    # 클로저로 현재 FD와 events를 캡처
    def epoll_callback(cb_fd: int, event_type: EVENT):
      """
      handle_interrupt() 호출 시 자동으로 실행되는 콜백

      이 함수가 epoll의 효율성의 핵심!
      - 인터럽트 발생 → 콜백 자동 호출 → ready_events에 추가
      - wait()는 그냥 ready_events 읽기만 하면 됨
      """
      self.stats["callback_invocations"] += 1

      # 이벤트 타입 변환 (EVENT -> epoll event mask)
      event_mask = 0
      if event_type == "read" and (events & EPOLLIN):
        event_mask |= EPOLLIN
      if event_type == "write" and (events & EPOLLOUT):
        event_mask |= EPOLLOUT

      if event_mask:
        # 준비된 이벤트 큐에 추가
        self.ready_events.append(EpollEvent(cb_fd, event_mask))
        print(f"[epoll] 콜백 호출! FD {cb_fd} 준비됨 (이벤트: {event_mask})")

    # 소켓의 wait_queue에 콜백 등록
    socket.wait_queue.append(epoll_callback)
    print(f"[epoll] FD {fd} 등록 완료 (이벤트 마스크: {events})")

  def unregister(self, fd: int) -> None:
    """
    FD를 epoll에서 제거

    C 언어 대응:
        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
    """
    if fd not in self.registered_fds:
      raise ValueError(f"FD {fd} not registered")

    del self.registered_fds[fd]
    self.stats["unregister_count"] += 1

    # 실제로는 wait_queue에서도 콜백을 제거해야 하지만
    # 교육용 단순화를 위해 생략
    # (실제 구현에서는 콜백 참조를 저장해두었다가 제거)

    print(f"[epoll] FD {fd} 등록 해제")

  def modify(self, fd: int, events: int) -> None:
    """
    등록된 FD의 이벤트 마스크 수정

    C 언어 대응:
        struct epoll_event ev;
        ev.events = EPOLLIN;  // 기존 EPOLLOUT 제거
        ev.data.fd = fd;
        epoll_ctl(epoll_fd, EPOLL_CTL_MOD, fd, &ev);
    """
    if fd not in self.registered_fds:
      raise ValueError(f"FD {fd} not registered (use register() instead)")

    self.registered_fds[fd] = events

    # 실제로는 wait_queue의 콜백도 업데이트해야 하지만
    # 교육용 단순화를 위해 생략
    # (새로 unregister + register 하는 것과 동일)

    print(f"[epoll] FD {fd} 이벤트 마스크 수정: {events}")

  def wait(
      self,
      maxevents: int = 10,
      timeout: float | None = None
  ) -> List[EpollEvent]:
    """
    등록된 FD 중 준비된 것들의 이벤트를 리턴

    Args:
        maxevents: 리턴할 최대 이벤트 수
        timeout: 타임아웃 (초)
            - None: 무한 대기 (이벤트가 올 때까지)
            - 0: 즉시 리턴 (폴링 모드)
            - > 0: 최대 대기 시간 (초)

    Returns:
        준비된 이벤트 리스트 (최대 maxevents개)

    C 언어 대응:
        struct epoll_event events[MAX_EVENTS];
        int n = epoll_wait(epoll_fd, events, MAX_EVENTS, timeout_ms);

        for (int i = 0; i < n; i++) {
            int fd = events[i].data.fd;
            uint32_t ev = events[i].events;

            if (ev & EPOLLIN) {
                // 읽기 준비됨
                recv(fd, buf, len, 0);
            }
        }

    핵심 차이점 (vs select):
        - select: 호출 시마다 O(n) 스캔
        - epoll:  ready_events 큐에서 O(1) 읽기!
    """
    self.stats["total_waits"] += 1
    start_time = time.time()

    while True:
      # 1. 이미 준비된 이벤트가 있으면 즉시 리턴
      if self.ready_events:
        events_to_return = self.ready_events[:maxevents]
        self.ready_events = self.ready_events[maxevents:]

        self.stats["total_events_returned"] += len(events_to_return)
        print(f"[epoll] {len(events_to_return)}개 이벤트 리턴 "
              f"(큐에서 즉시 읽기 - O(1))")
        return events_to_return

      # 2. 준비된 이벤트가 없으면, 한 번 폴링으로 확인
      # (콜백이 아직 호출 안 됐을 수 있음)
      for fd, event_mask in self.registered_fds.items():
        if event_mask & EPOLLIN and self.kernel.check_ready(fd, "read"):
          self.ready_events.append(EpollEvent(fd, EPOLLIN))
        if event_mask & EPOLLOUT and self.kernel.check_ready(fd, "write"):
          self.ready_events.append(EpollEvent(fd, EPOLLOUT))

      # 폴링 후 이벤트 있으면 위로 돌아가서 리턴
      if self.ready_events:
        continue

      # 3. 타임아웃 체크
      if timeout is not None:
        elapsed = time.time() - start_time
        if timeout == 0:
          # 폴링 모드: 즉시 리턴
          return []
        elif elapsed >= timeout:
          # 타임아웃 발생
          print(f"[epoll] Timeout ({timeout:.1f}초 경과)")
          return []

      # 4. 짧은 대기
      # 실제로는 커널이 이벤트 큐로 효율적으로 관리
      time.sleep(0.01)

  def get_stats(self) -> Dict[str, int]:
    """교육용 통계 정보 리턴"""
    return self.stats.copy()
