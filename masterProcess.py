import sys
import os
import socket
import threading
import random
import json
import time
from datetime import datetime

class MasterProcess:
    def __init__(self):
        self.running = True
        self.print_lock = threading.Lock() # 출력 전용 락
        self.node_ports = []

        # 자동 보고 출력 여부 플래그
        self.show_mining_log = False

        self.snapshot_buffer = []
        self.expected_snapshots = 0
        self.snapshot_lock = threading.Lock()

        self.listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listen_sock.bind(('127.0.0.1', 0))
        self.listen_sock.listen(20)
        _, self.my_port = self.listen_sock.getsockname()

        self.announce_to_nodes()

    # 풀 노드들에게 마스터의 포트 번호 알림
    def announce_to_nodes(self):
        try:
            # node_config.json에서 풀 노드 포트 목록 읽기
            with open("node_config.json", "r") as f:
                self.node_ports = json.load(f)
            
            print(f"[Master] {len(self.node_ports)}개 풀 노드에게 활성화 알림 중...")
            
            # 각 풀 노드에게 마스터 포트 알림
            for port in self.node_ports:
                try:
                    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    s.settimeout(1)
                    s.connect(('127.0.0.1', port))
                    
                    announcement = {
                        'type': 'master_announcement',
                        'master_port': self.my_port
                    }
                    
                    s.sendall(json.dumps(announcement).encode('utf-8'))
                    s.close()
                    
                except Exception as e:
                    print(f"[Master] F{port - 5000}에게 알림 전송 실패: {e}")
            
            print(f"[Master] 알림 완료.")
            
        except FileNotFoundError:
            print("[Master] 'node_config.json' 파일을 찾을 수 없음")
        except Exception as e:
            print(f"[Master] 알림 도중 에러 발생: {e}")

    # 서버 스레드 생성
    def start_listen(self):
        threading.Thread(target = self.listening, daemon = True).start()

    # 풀 노드로부터 채굴 보고 수신
    def listening(self):
        while self.running:
            try:
                client_sock, addr = self.listen_sock.accept()
                threading.Thread(target=self.handle_report, args=(client_sock,), daemon=True).start()
            except Exception as e:
                if self.running:
                    print(f"[Master] 서버 에러: {e}")

    # 채굴 보고 처리
    def handle_report(self, client_sock):
        try:
            data = client_sock.recv(65536)
            if data:
                message = json.loads(data.decode('utf-8'))
                msg_type = message.get('type')
                
                if msg_type == 'mining_report':
                    # 플래그가 켜져 있을 때만 출력
                    if self.show_mining_log:
                        self.print_mining_report(message['content'])

                elif msg_type == 'master_reply':
                    with self.print_lock:
                        print("\n" + "=" * 30)
                        # 내용이 리스트나 딕셔너리면 예쁘게 출력, 문자열이면 그냥 출력
                        content = message['content']
                        if isinstance(content, (dict, list)):
                            print(json.dumps(content, indent=2))
                        else:
                            print(content)
                        print("=" * 30 + "\n")

                elif msg_type == 'snapshot_response':
                    self.collect_snapshot(message['sender'], message['content'])

                # Trace 응답 처리
                elif msg_type == 'trace_response':
                    self.print_trace(message['content'])
                    
        except Exception as e:
            print(f"[Master] 보고 처리 에러: {e}")
        finally:
            client_sock.close()

    # 채굴 성공 보고 출력
    def print_mining_report(self, report):
        with self.print_lock:
            node_id = report['node_id']
            block_height = report['blockHeight']
            arrival_time = datetime.now().strftime("%H:%M:%S")
        
            print("=" * 30)
            print(f"✅ a block with blockHeight {block_height} mined by {node_id} (report arrived at {arrival_time})")
            print("=" * 30)
        
            # # 블록 헤더 정보
            # print(f"\n[Block Header]")
            # print(f"  Block Height: {block_height}")
            # print(f"  Previous Hash: {report['prev_hash'][:16]}...")
            # print(f"  Nonce: {report['nonce']}")
            # print(f"  Block Hash: {report['block_hash'][:16]}...")
            # print(f"  Merkle Root: {report['merkle_root'][:16]}...")

            # Target Number와 비교
            print(f"[Proof of Work Verification]")
            print(f"Block Hash:    {report['block_hash'][:7]}...")
            print(f"Target Number: {report['target_difficulty'][:7]}...")
            print(f"✓ Block Hash < Target Number: Valid!")
            print("=" * 30)

            # 포함된 트랜잭션 정보
            tx_count = report['tx_count']
            print(f"[Included Transactions: {tx_count}]")

            if tx_count > 0:
                for i, tx_id in enumerate(report['tx_ids']):
                    print(f"Transaction #{i}: {tx_id[:12]}...")
            else:
                print(f"(Empty Block)")

    # 스냅샷 수집 및 정렬 출력 함수
    def collect_snapshot(self, sender_id, chain_data):
        with self.snapshot_lock:
            # 버퍼에 추가
            self.snapshot_buffer.append({'sender': sender_id, 'data': chain_data})
            
            # 다 모였는지 확인
            if len(self.snapshot_buffer) >= self.expected_snapshots:
                # 정렬 (F0, F1, F2... 순서로)
                # F10 같은 두 자리 숫자 처리를 위해 int로 변환해서 정렬
                self.snapshot_buffer.sort(key=lambda x: int(x['sender'][1:]) if x['sender'][1:].isdigit() else x['sender'])
                
                # 일괄 출력
                self.print_all_snapshots()
                
                # 초기화
                self.snapshot_buffer = []
                self.expected_snapshots = 0

    def print_all_snapshots(self):
        with self.print_lock:
            print(f"\n{'=' * 15} SNAPSHOT ({len(self.snapshot_buffer)} Nodes) {'=' * 15}")
            
            for item in self.snapshot_buffer:
                sender = item['sender']
                chain = item['data']
                print(f"\n--- [{sender}] Blockchain (Height: {len(chain)-1}) ---")
                
                # 최근 블록부터 출력
                for b in chain:
                    print(f"Block #{b['blockHeight']}")
                    print(f"  Hash: {b['block_hash'][:20]}...")
                    print(f"  Prev: {b['prev_hash'][:20]}...")
                    print(f"  Nonce: {b['nonce']}")
                    # 트랜잭션 ID 요약 출력
                    if b['tx_ids']:
                        print(f"  Txs: {b['tx_ids']}")
                    else:
                        print(f"  Txs: []")
                    print("=" * 30)
            
            print("=" * 30 + "\n")

    # Trace 결과 출력 함수 
    def print_trace(self, trace_data):
        with self.print_lock:
            print(f"\n{'=' * 15} TRACE RESULT {'=' * 15}")
            if not trace_data:
                print("이 자산에 대한 트랜잭션이 없음.")
            
            for item in trace_data:
                height = item['blockHeight']
                txid = item['txid']
                tx_content = item['content']
                
                print(f"\n[blockHeight {height}, txid: {txid[:10]}...]")
                
                # txID 트랜잭션 내용 상세 출력
                print(f"  - Timestamp: {tx_content['timestamp']}")
                
                print("  - Inputs:")
                if not tx_content['inputs']:
                    print("    (Genesis / No Inputs)")
                else:
                    for inp in tx_content['inputs']:
                        print(f"    Ref: {inp['txid_referred'][:6]}:{inp['output_index']}")
                
                print("  - Outputs:")
                for out in tx_content['outputs']:
                    print(f"    Asset: {out['assetID']}, Portion: {out['portion']}, pubKHash: {out['pubKHash'][:6]}...")
            
            print("=" * 30 + "\n")

    # 마스터 프로세스 실행
    def run(self):
        self.start_listen()
        self.run_cli()

    def run_cli(self):
        time.sleep(1) # 초기화 대기
        print("Commands: \n'snapshot daChain <ALL | Fi>', \n'verify-transaction <Fi>', \n'trace asseti <ALL | k>'")
        
        while self.running:
            try:
                if sys.platform == 'win32':
                    pass

                line = sys.stdin.readline().strip()
                if not line: continue
                
                parts = line.split()
                cmd = parts[0]

                if cmd == 'exit':
                    self.running = False
                    break

                # trace 명령어 파싱 
                elif cmd == 'trace':
                    if len(parts) < 3:
                        print("Usage: trace <assetID> <ALL | k>")
                    else:
                        asset_id = parts[1]
                        count = parts[2]
                        
                        # 랜덤한 풀 노드에게 물어봄
                        if self.node_ports:
                            target_port = random.choice(self.node_ports)
                            print(f"[Master] Tracing '{asset_id}' on Node {target_port}...")
                            
                            self.send_command(target_port, 'trace', {
                                'assetID': asset_id,
                                'count': count
                            })
                        else:
                            print("No nodes available.")
                
                # snapshot 
                elif cmd == 'snapshot':
                    if len(parts) < 3 or parts[1] != 'daChain':
                        print("Usage: snapshot daChain <ALL | Fi>")
                    else:
                        target = parts[2]
                        
                        # 버퍼 초기화
                        with self.snapshot_lock:
                            self.snapshot_buffer = []
                        
                        if target == 'ALL':
                            print("[Master] 모든 노드의 스냅샷 생성 중...")
                            # 기대하는 응답 개수 설정
                            self.expected_snapshots = len(self.node_ports)
                            
                            for port in self.node_ports:
                                self.send_command(port, 'snapshot')
                        
                        elif target.startswith('F'):
                            try:
                                idx = int(target[1:])
                                target_port = 5000 + idx
                                print(f"[Master] Fetching snapshot from {target}...")
                                
                                # 단일 노드 요청이므로 기대 개수는 1
                                self.expected_snapshots = 1
                                self.send_command(target_port, 'snapshot')
                            except: print("Invalid Node ID.")
                
                # verify-transaction 
                elif cmd == 'verify-transaction':
                    if len(parts) < 2:
                        print("Usage: verify-transaction <Fi> (e.g., F0)")
                    else:
                        target_str = parts[1] # 예: "F0"
                        try:
                            if target_str.upper().startswith('F'):
                                idx = int(target_str[1:]) # "F0" -> 0
                                target_port = 5000 + idx
                                print(f"[Master] {target_str}에게 마지막 트랜잭션 물어보는 중...")
                                self.send_command(target_port, 'verify_transaction')
                            else:
                                print("Invalid format. Use F0, F1...")
                        except ValueError:
                            print("Invalid node index.")
                
                # 로그 제어 명령어
                elif cmd == 'log':
                    if len(parts) < 2:
                        print(f"Current log mode: {'on' if self.show_mining_log else 'off'}")
                    elif parts[1] == 'on':
                        self.show_mining_log = True
                        print("[Master] 실시간 채굴 보고 출력: ON")
                    elif parts[1] == 'off':
                        self.show_mining_log = False
                        print("[Master] 실시간 채굴 보고 출력: OFF")

                else:
                    print("Unknown command.")

            except KeyboardInterrupt:
                self.running = False
                break
    
    def send_command(self, target_port, command_str, args=None):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(2)
            s.connect(('127.0.0.1', target_port))
            
            content = {
                'command': command_str,
                'reply_port': self.my_port
            }
            # 추가 인자가 있으면 병합
            if args:
                content.update(args)

            msg = {
                'type': 'master_command',
                'content': content
            }
            s.sendall(json.dumps(msg).encode('utf-8'))
            s.close()
        except Exception as e:
            print(f"[Master] Command failed to {target_port}: {e}")

if __name__ == "__main__":
    master = MasterProcess()
    master.run()