from typing import Callable, List, Literal
from dataclasses import dataclass, field

EVENT = Literal["read", "write"]
MIN_WRITE_SPACE = 10

# POSIX errno 시뮬레이션
# C에서 fcntl(fd, F_SETFL, O_NONBLOCK) 설정 후
# recv()가 -1을 리턴하고 errno = EWOULDBLOCK을 설정하는 것을 시뮬레이션
EWOULDBLOCK = "EWOULDBLOCK"

@dataclass
class KernelSocket:
  fd: int
  recv_buffer: List[bytes] = field(default_factory=list)
  send_buffer: List[bytes] = field(default_factory=list)
  wait_queue: List[Callable[[int, EVENT], None]] = field(default_factory=list)

  # For server sockets: pending connections (client_fd, address)
  connection_queue: List[tuple[int, str]] = field(default_factory=list)

  non_blocking: bool = False

  def has_data_to_read(self) -> bool:
    return len(self.recv_buffer) > 0

  def has_space_to_write(self) -> bool:
    return len(self.send_buffer) < MIN_WRITE_SPACE
