from typing import Dict, List
import time

from blocking.socket import EVENT, KernelSocket, EWOULDBLOCK

class Kernel:

  def __init__(self) -> None:
    self.sockets: Dict[int, KernelSocket] = {}
    self.next_fd: int = 3

  def create_socket(self) -> int:
    fd = self.next_fd
    self.next_fd += 1
    self.sockets[fd] = KernelSocket(fd)
    return fd

  def listen(self, fd: int, backlog: int = 5) -> None:
    """소켓을 리스닝(연결 대기) 모드로 설정"""
    if fd not in self.sockets:
      return
    # 실제 OS에서는 backlog 크기만큼의 연결 대기 큐를 생성
    pass

  def accept(self, fd: int) -> tuple[int, str]:
    """클라이언트 연결 수락 (Blocking)"""
    if fd not in self.sockets:
      raise ValueError("Invalid file descriptor")

    server_socket = self.sockets[fd]

    # 연결 요청이 들어올 때까지 대기 (Blocking)
    while not server_socket.connection_queue:
      time.sleep(0.1)

    client_fd, client_addr = server_socket.connection_queue.pop(0)
    return client_fd, client_addr

  def _simulate_new_connection(self, server_fd: int, client_addr: str = "127.0.0.1") -> int:
    """(시뮬레이션 용) 새로운 클라이언트가 연결을 시도함"""
    if server_fd not in self.sockets:
      return -1

    # 새로운 통신용 소켓 생성
    client_fd = self.create_socket()

    # 서버 소켓의 대기열에 추가
    server_socket = self.sockets[server_fd]
    server_socket.connection_queue.append((client_fd, client_addr))

    # 대기 중인 서버에 알림 (인터럽트 발생)
    # 실제로는 accept() 에서 깨어남
    return client_fd


  def set_non_blocking(self, fd: int) -> None:
    """fcntl(fd, F_SETFL, O_NONBLOCK)"""
    if fd in self.sockets:
      self.sockets[fd].non_blocking = True

  def handle_interrupt(self, fd: int, data: bytes):
    """
    실제 플로우 (가정)

    1. NIC 가 패킷 수신
    2. DMA 로 커널 메모리에 복사
    3. 하드웨어 인터럽터 발생
    4. 인터럽터 핸들러 실행 -> 이 함수 실행
    """
    if fd not in self.sockets:
      return

    socket = self.sockets[fd]
    socket.recv_buffer.append(data)

    for callback in socket.wait_queue:
      callback(fd, "read")

  def check_ready(self, fd: int, event_type: EVENT) -> bool:
    if fd not in self.sockets:
      return False

    socket = self.sockets[fd]
    if event_type == "read":
      return socket.has_data_to_read()
    elif event_type == "write":
      return socket.has_space_to_write()

  def recv(self, fd: int) -> bytes | str:
    """
    소켓으로부터 데이터 수신

    Returns:
        bytes: 수신된 데이터
        EWOULDBLOCK: Non-blocking 모드에서 데이터가 없을 때

    C 언어 대응:
        ssize_t n = recv(fd, buf, len, 0);
        if (n < 0 && errno == EWOULDBLOCK) { ... }
    """
    if fd not in self.sockets:
      raise ValueError("Invalid file descriptor")

    socket = self.sockets[fd]

    # Blocking IO simulation
    # 데이터가 없으면 데이터가 들어올 때까지 무한 대기 (Blocking)
    if not socket.has_data_to_read():
      if socket.non_blocking:
        # Non-blocking 모드: 데이터가 없으면 EWOULDBLOCK 리턴
        # C의 errno = EWOULDBLOCK 시뮬레이션
        return EWOULDBLOCK

      # Blocking 모드: 데이터가 올 때까지 대기
      # CPU 를 점유하지 않고 대기하는 것을 시뮬레이션
      # 실제로는 OS 가 프로세스를 Sleep 상태로 만들고 다른 프로세스에게 CPU 를 넘김
      while not socket.has_data_to_read():
        time.sleep(0.1)

    return socket.recv_buffer.pop(0)

  def select(
      self,
      read_fds: List[int],
      write_fds: List[int] | None = None,
      timeout: float | None = None
  ) -> tuple[List[int], List[int]]:
    """
    I/O Multiplexing - select 시스템 콜 시뮬레이션

    여러 파일 디스크립터를 동시에 모니터링하고, 하나라도 준비되면 리턴

    Args:
        read_fds: 읽기 준비 상태를 확인할 FD 리스트
        write_fds: 쓰기 준비 상태를 확인할 FD 리스트 (None이면 빈 리스트)
        timeout: 타임아웃 (초)
            - None: 무한 대기 (하나라도 준비될 때까지)
            - 0: 즉시 리턴 (폴링 모드)
            - > 0: 최대 대기 시간 (초)

    Returns:
        (ready_read, ready_write): 준비된 FD 리스트

    C 언어 대응:
        fd_set rfds, wfds;
        FD_ZERO(&rfds);
        FD_SET(fd1, &rfds);
        FD_SET(fd2, &rfds);

        struct timeval tv = {.tv_sec = 5, .tv_usec = 0};
        int n = select(max_fd + 1, &rfds, &wfds, NULL, &tv);

        for (int fd = 0; fd <= max_fd; fd++) {
            if (FD_ISSET(fd, &rfds)) {
                // fd is ready for reading
            }
        }

    교육적 포인트:
        - O(n) 복잡도: 모든 FD를 체크해야 함
        - Blocking: timeout=None이면 준비될 때까지 대기
        - FD_SETSIZE 제한 (C에서는 보통 1024, 우리는 무제한)
    """
    if write_fds is None:
      write_fds = []

    start_time = time.time()
    check_count = 0  # 교육용 메트릭: 총 체크 횟수

    # 교육용 경고: FD 개수가 많을 때
    total_fds = len(read_fds) + len(write_fds)
    if total_fds > 1024:
      print(f"[WARNING] FD 개수({total_fds})가 FD_SETSIZE(1024)를 초과!")
      print(f"[WARNING] 실제 select()에서는 컴파일 에러 또는 런타임 버그 발생")

    while True:
      ready_read = []
      ready_write = []

      # O(n) 폴링: 모든 FD를 순회하며 확인
      for fd in read_fds:
        check_count += 1
        if self.check_ready(fd, "read"):
          ready_read.append(fd)

      for fd in write_fds:
        check_count += 1
        if self.check_ready(fd, "write"):
          ready_write.append(fd)

      # 하나라도 준비되었으면 즉시 리턴
      if ready_read or ready_write:
        print(f"[select] {len(ready_read + ready_write)}개 FD 준비됨 "
              f"(총 {check_count}번 체크 - O(n))")
        return ready_read, ready_write

      # 타임아웃 체크
      if timeout is not None:
        elapsed = time.time() - start_time
        if timeout == 0:
          # 폴링 모드: 즉시 리턴
          return [], []
        elif elapsed >= timeout:
          # 타임아웃 발생
          print(f"[select] Timeout ({timeout:.1f}초 경과)")
          return [], []

      # 짧은 대기 후 재확인
      # 실제로는 커널이 효율적으로 대기 (프로세스 Sleep)
      time.sleep(0.01)
