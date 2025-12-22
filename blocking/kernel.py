from typing import Dict
import time

from blocking.socket import EVENT, KernelSocket

class Kernel:

  def __init__(self) -> None:
    self.sockets: Dict[int, KernelSocket] = {}
    self.next_fd: int = 3
  
  def create_socket(self) -> int:
    fd = self.next_fd
    self.next_fd += 1
    self.sockets[fd] = KernelSocket(fd)
    return fd
  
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

  def recv(self, fd: int) -> bytes:
    if fd not in self.sockets:
      raise ValueError("Invalid file descriptor")
    
    socket = self.sockets[fd]
    
    # Blocking IO simulation
    # 데이터가 없으면 데이터가 들어올 때까지 무한 대기 (Blocking)
    while not socket.has_data_to_read():
      if socket.non_blocking:
        raise BlockingIOError("Resource temporarily unavailable")
      
      # CPU 를 점유하지 않고 대기하는 것을 시뮬레이션
      # 실제로는 OS 가 프로세스를 Sleep 상태로 만들고 다른 프로세스에게 CPU 를 넘김
      time.sleep(0.1)
    
    return socket.recv_buffer.pop(0)
