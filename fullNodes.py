import sys          # 명령어 인수를 받아야 함
import os
import socket
import threading
import random
import json
import time
from daChain import Block, Transaction, hashing, verify_sig

# full 노드 객체
class FullNode :
    def __init__(self, node_id, port):
        self.node_id = node_id                              # F0, F1, F2, ...
        self.host = '127.0.0.1'                             # localhost
        self.port = port                                    # 5000, 5001, 5002, ...
        self.master_port = None                             # 마스터 포트 (나중에 설정됨)
        self.peers = []                                     # 이웃 노드 목록 (host, port)
        self.running = True
        self.blockchain = [load_genesis_block()]            # 블록체인 초기화
        self.mempool = []                                   # 트랜잭션 멤풀
        self.utxo_set = {}                                  # UTXO 집합
        self.rebuild_utxo_set()
        self.target_difficulty = "00000" + "f" + "f" * 58   # 타겟 넘버 설정
        self.lock = threading.Lock()

        # 서버 소켓
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)      # IP/TCP
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)    # 포트번호 재사용 설정
        self.server_socket.bind((self.host, self.port))                             # IP, 포트번호 할당
        self.server_socket.listen(10)                                               # 수신 대기

    # 이웃 노드 연결
    def add_peer(self, host, port):
        if (host, port) not in self.peers and (host, port) != (self.host, self.port):   # 노드가 본인이 아니고 이웃 노드 목록에 없는 경우
            self.peers.append((host, port))                                             # 해당 노드를 이웃으로 추가

    # 서버 스레드 생성
    def start_listen(self):
        threading.Thread(target = self.listening, daemon = True).start()

    # 통신 대기
    def listening(self):
        while self.running:
            try:
                client_sock, addr = self.server_socket.accept()                             # 상대와 통신할 소켓과 상대의 주소 할당
                threading.Thread(target = self.handle_client, args = (client_sock,), daemon = True).start()   # 통신 스레드 생성
            except Exception as e:
                print(f"[{self.node_id}] 서버 에러: {e}")

    # 채굴 스레드 생성
    def start_mine(self):
        threading.Thread(target = self.mine_block, daemon = True).start()

    # 채굴
    def mine_block(self):
        M = 8   # 한 블록에 들어갈 최대 트랜잭션 수, 권장 M값 = 8
        print(f"[{self.node_id}] 채굴 시작. 타겟 넘버: {self.target_difficulty[:7]}...")
        
        while self.running:
            # 멤풀 청소
            with self.lock:
                valid_mempool = []
                for tx in self.mempool:
                    if self.verify_transaction(tx): 
                        valid_mempool.append(tx)
                self.mempool = valid_mempool
                # 블록 후보 선정
                candidate_txs = []
                spent_in_this_block = set() # 이번 블록에서 사용된 UTXO 기록장
                
                for tx in self.mempool:
                    if len(candidate_txs) >= M: break
                    
                    is_double_spend = False
                    # 이 트랜잭션의 Input들이 이미 앞선 트랜잭션에 의해 쓰였는지 확인
                    for inp in tx.inputs:
                        outpoint = f"{inp['txid_referred']}:{inp['output_index']}"
                        if outpoint in spent_in_this_block:
                            is_double_spend = True
                            break
                    
                    # 충돌하지 않는 경우에만 담음
                    if not is_double_spend:
                        candidate_txs.append(tx)
                        # 사용된 Input 기록
                        for inp in tx.inputs:
                            outpoint = f"{inp['txid_referred']}:{inp['output_index']}"
                            spent_in_this_block.add(outpoint)

                # 새 블록 객체 생성
                last_block = self.blockchain[-1]
                new_block = Block(
                    blockHeight = last_block.blockHeight + 1,
                    prev_hash = last_block.block_hash,
                    transactions = candidate_txs
                )

            start_time = time.time()
            
            # PoW 시도
            while self.running:
                # 체인 변경 감지
                if self.blockchain[-1].block_hash != new_block.prev_hash:
                    # print(f"[{self.node_id}] 블록체인 갱신됨. 재시작...")
                    break 

                current_hash = new_block.calculate_block_hash()
                
                if current_hash < self.target_difficulty:
                    new_block.block_hash = current_hash
                
                    with self.lock:
                        if self.blockchain[-1].blockHeight >= new_block.blockHeight:
                            break

                        if self.handle_new_block(new_block):
                            elapsed = time.time() - start_time
                            tx_ids = [tx.txid[:6] for tx in candidate_txs]
                            print(f"[{self.node_id}] ⛏️ 블록 #{new_block.blockHeight} (Tx: {len(candidate_txs)}) {tx_ids} ({elapsed:.2f}s)")
                            
                            self.report_to_master(new_block)
                            self.broadcast_block(new_block, self.node_id)
                                            
                    break 
                
                new_block.nonce += 1
            
            # 빈 블록 연속 채굴 방지
            if not candidate_txs: 
                time.sleep(0.5)

    # 통신
    def handle_client(self, client_sock):
        try:
            data = client_sock.recv(65536)                  # 상대 메시지 수신
            if data: 
                message = json.loads(data.decode('utf-8'))  # 메시지 인코딩 후 json 변환
                self.process_message(message)               # 메시지 내용을 처리하는 함수로 넘김
        except Exception:
            pass
        finally:
            client_sock.close()

    # 메시지 분류 및 처리
    def process_message(self, message):
        msg_type = message.get('type')
        sender = message.get('sender')
        content = message.get('content')

        # 0. 마스터 명령 처리
        if msg_type == 'master_command':
            command = content.get('command')
            reply_port = content.get('reply_port')
            
            # verify_transaction: 최신 트랜잭션 검증 명령
            if command == 'verify_transaction':
                # 검증 대상 선택: 멤풀의 첫 번째 트랜잭션 (없으면 마지막 블록의 첫 번째)
                target_tx = None
                if self.mempool:
                    target_tx = self.mempool[0]
                elif len(self.blockchain) > 1 and self.blockchain[-1].transactions:
                    target_tx = self.blockchain[-1].transactions[0]
                
                if target_tx:
                    report_str = self.generate_verification_report(target_tx)
                else:
                    report_str = f"[{self.node_id}] 검증 가능한 트랜잭션 없음. (빈 멤풀 & 제네시스 블록만 존재)"
                
                # 응답 전송
                self.send_direct_to_port(reply_port, {'type': 'master_reply', 'content': report_str})

            # snapshot: 내 블록체인 전체 정보 보내기
            elif command == 'snapshot':
                chain_dump = []
                # 가장 최근의 채굴된 블록부터 그 이전 블록들 순서로
                for b in reversed(self.blockchain):
                    chain_dump.append({
                        'blockHeight': b.blockHeight,
                        'block_hash': b.block_hash,
                        'prev_hash': b.prev_hash,
                        'nonce': b.nonce,
                        'merkle_root': b.merkle_root,
                        'tx_count': len(b.transactions),
                        'tx_ids': [tx.txid[:6] for tx in b.transactions]
                    })
                
                # 응답 전송 
                response = {
                    'type': 'snapshot_response', 
                    'sender': self.node_id,
                    'content': chain_dump
                }
                self.send_direct_to_port(reply_port, response)

            # trace: 특정 자산의 거래 기록 추적 
            elif command == 'trace':
                asset_id = content.get('assetID')
                count_param = content.get('count') # 'ALL' 또는 숫자
                
                target_count = float('inf')
                if count_param != 'ALL':
                    try: target_count = int(count_param)
                    except: pass

                trace_result = []
                found_count = 0

                # 최근부터 시작하여 탐색
                for block in reversed(self.blockchain):
                    # 블록 내 트랜잭션도 역순으로 탐색
                    for tx in reversed(block.transactions):
                        # 이 트랜잭션이 해당 assetID를 다루는지 확인 (Output만 봐도 충분)
                        if any(out['assetID'] == asset_id for out in tx.outputs):
                            trace_result.append({
                                'blockHeight': block.blockHeight,
                                'txid': tx.txid,
                                'content': tx.to_dict()
                            })
                            found_count += 1
                            
                        if found_count >= target_count:
                            break
                    if found_count >= target_count:
                        break
                
                # 응답 전송
                response = {
                    'type': 'trace_response',
                    'sender': self.node_id,
                    'content': trace_result
                }
                self.send_direct_to_port(reply_port, response)

        # 1. 마스터 프로세스 등록
        elif msg_type == 'master_announcement':
            self.master_port = message.get('master_port')
            print(f"[{self.node_id}] 마스터 프로세스와 연결됨 (Port: {self.master_port})")
            return

        # 2. 블록 수신
        elif msg_type == 'block':
            # 이미 아는 블록이면 무시
            if any(b.block_hash == content['block_hash'] for b in self.blockchain): 
                return

            # 블록 객체 복원
            tx_objs = [Transaction(inputs=t['inputs'], outputs=t['outputs']) for t in content['transactions']]
            for i, tx in enumerate(tx_objs): 
                tx.txid = content['transactions'][i]['txid']
            new_block = Block(content['blockHeight'], content['prev_hash'], tx_objs)
            new_block.nonce = content['nonce']
            new_block.merkle_root = content['merkle_root']
            new_block.block_hash = content['block_hash']

            # 블록 자체 유효성 검증
            if not self.verify_block(new_block):
                # print(f"[{self.node_id}] {sender}로부터 받은 유효하지 않은 블록을 드랍.")
                return
            
            # 정상 연결: 내 마지막 블록 바로 다음 블록임
            if new_block.prev_hash == self.blockchain[-1].block_hash:
                if self.handle_new_block(new_block):
                    self.broadcast_block(new_block, sender)

            # 더 긴 체인 발견
            elif new_block.blockHeight > self.blockchain[-1].blockHeight:
                self.request_chain(sender)
                self.broadcast_block(new_block, sender)

        # 3. 사용자의 UTXO 집합 요청
        elif msg_type == 'req_utxo':
            reply_port = content['reply_port'] # 응답받을 포트
            
            # UTXO 집합을 리스트로 변환
            response_utxos = []
            for outpoint, data in self.utxo_set.items():
                txid, idx = outpoint.split(':')
                response_utxos.append({
                    "txid": txid,
                    "index": int(idx),
                    "portion": data['portion'],
                    "assetID": data['assetID'],
                    "pubKHash": data['pubKHash'] 
                })

            # 변환된 리스트 전송
            self.send_direct_to_port(reply_port, {'type': 'res_utxo', 'content': response_utxos})

        # 4. 체인 요청/응답
        elif msg_type == 'request_chain':
            chain_data = [b.to_dict() for b in self.blockchain]
            self.send_direct(sender, {'type': 'chain_response', 'content': chain_data})
        
        elif msg_type == 'chain_response':
            self.attempt_chain_reorg(content)

        # 5. 트랜잭션 수신
        elif msg_type == 'transaction':
            try:
                tx = Transaction(inputs=content['inputs'], outputs=content['outputs'])
                tx.timestamp = content['timestamp']
                tx.txid = content['txid']
            except: 
                return

            # 1차 중복 체크
            if any(t.txid == tx.txid for t in self.mempool): 
                return

            # print(f"[{self.node_id}] 트랜잭션[{tx.txid[:6]}] 검증 중...")   
            
            if self.verify_transaction(tx): # 유효성 검증
                # 멤풀 추가
                with self.lock:
                    # 다시 한 번 중복 체크
                    if any(t.txid == tx.txid for t in self.mempool):
                        return
                    self.mempool.append(tx)
                
                # 전파
                # print(f"[{self.node_id}] 트랜잭션[{tx.txid[:6]}] 추가됨. 전파...")
                self.broadcast_transaction(tx, sender)
                
            else:
                pass

    # 전송 스레드 함수
    def send_thread(self, peer, data_bytes):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(1)
            s.connect(peer)
            s.sendall(data_bytes)
            s.close()
        except: 
            pass

    # 상대방 지정해서 직접 메시지 보내는 함수
    def send_direct(self, target_id, msg):
        try:
            port = 5000 + int(target_id[1:])
            data = json.dumps(msg).encode('utf-8')
            threading.Thread(target = self.send_thread, args = (('127.0.0.1', port), data), daemon = True).start()
        except: 
            pass

    # 포트로 직접 쏘는 함수
    def send_direct_to_port(self, port, msg):
        try:
            data = json.dumps(msg).encode('utf-8')
            threading.Thread(target = self.send_thread, args = (('127.0.0.1', port), data), daemon = True).start()
        except: 
            pass

    # 블록 유효성 검증 
    def verify_block(self, block):
        # PoW 검증: 해시값이 Target보다 작은지 확인
        calculated_hash = block.calculate_block_hash()
        if calculated_hash >= self.target_difficulty:
            # print(f"[{self.node_id}] 유효하지 않은 블록: 작업 증명 실패 (해시값 {calculated_hash[:10]} > 타겟 넘버)")
            return False
        
        # 해시 무결성 검증: 블록에 적힌 해시와 계산된 해시가 같은지
        if block.block_hash != calculated_hash:
            # print(f"[{self.node_id}] 유효하지 않은 블록: 해시값 불일치")
            return False

        # 머클 루트 검증
        calculated_root = block.calculate_merkle_root()
        if block.merkle_root != calculated_root:
            # print(f"[{self.node_id}] 유효하지 않은 블록: 머클 루트 불일치")
            return False

        return True

    # 블록을 체인에 추가하는 함수
    def handle_new_block(self, block):
        if block.blockHeight <= self.blockchain[-1].blockHeight:
            return False

        # 이미 체인에 포함된 트랜잭션 체크
        existing_txids = set()
        for b in self.blockchain:
            for tx in b.transactions:
                existing_txids.add(tx.txid)

        for tx in block.transactions:
            if tx.txid in existing_txids:
                # print(f"[{self.node_id}] 거부: 블록에 이미 포함된 트랜잭션 발견 ({tx.txid[:6]})")
                return False

        # UTXO 이중 사용 체크 (같은 UTXO를 두 번 쓰려고 하는지)
        current_utxos = set(self.utxo_set.keys())  # 현재 사용 가능한 UTXO

        for tx in block.transactions:
            if tx.inputs:  # 제네시스 트랜잭션 제외
                for inp in tx.inputs:
                    outpoint = f"{inp['txid_referred']}:{inp['output_index']}"

                    # UTXO 집합에도 없고, 이 블록의 다른 트랜잭션 Output도 아니면 거부
                    if outpoint not in current_utxos:
                        # 멤풀 체크 (연속 거래)
                        found = False
                        for pending_tx in self.mempool:
                            if pending_tx.txid == inp['txid_referred']:
                                found = True
                                break
                                
                        if not found:
                            # print(f"[{self.node_id}] 거부: UTXO {outpoint[:16]}... 이미 사용됨 또는 존재하지 않음")
                            return False

        self.blockchain.append(block)
        self.update_utxo_set(block)

        # 멤풀 정리
        mined_txids = set(tx.txid for tx in block.transactions)
        self.mempool = [tx for tx in self.mempool if tx.txid not in mined_txids]

        # print(f"[{self.node_id}] 블록체인 갱신: 높이 {block.blockHeight}")
        return True

    # 블록 전파 함수
    def broadcast_block(self, block, sender_id):
        # 전파할 메시지 구성
        msg = {'type': 'block', 'sender': self.node_id, 'content': block.to_dict()}
        data = json.dumps(msg).encode('utf-8')
        
        # sender_id 파싱 
        sender_port = -1
        if isinstance(sender_id, str) and sender_id.startswith('F'):
            try: 
                sender_port = 5000 + int(sender_id[1:])
            except: 
                pass

        # 나한테 보낸 사람 제외하고 전송
        for peer in self.peers:
            if peer[1] != sender_port:
                threading.Thread(target=self.send_thread, args = (peer, data), daemon = True).start()

    # 마스터 프로세스에게 채굴 보고하는 함수
    def report_to_master(self, block):
        # 마스터가 아직 안 켜졌거나 연결 안 됐으면 패스
        if self.master_port is None: 
            return

        # 보고서 내용 구성
        report_content = {
            'node_id': self.node_id,
            'blockHeight': block.blockHeight,
            'prev_hash': block.prev_hash,
            'nonce': block.nonce,
            'block_hash': block.block_hash,
            'merkle_root': block.merkle_root,
            'target_difficulty': self.target_difficulty,
            'tx_count': len(block.transactions),
            'tx_ids': [tx.txid for tx in block.transactions] # 트랜잭션 ID 목록
        }

        # 전송 
        msg = {
            'type': 'mining_report',
            'content': report_content
        }
        self.send_direct_to_port(self.master_port, msg)

    # 트랜잭션 유효성 검증
    def verify_transaction(self, tx):
        # 제네시스 트랜잭션 예외 처리
        if not tx.inputs: 
            return True 

        # 검증을 위한 변수 초기화
        input_sum = 0
        output_sum = 0
        target_asset_id = None
    
        # Input 검증
        for i, inp in enumerate(tx.inputs):
            outpoint = f"{inp['txid_referred']}:{inp['output_index']}"

           # UTXO 집합에서 찾기
            if outpoint in self.utxo_set:
                referenced_utxo = self.utxo_set[outpoint]

            # 멤풀에서 찾기
            else:
                found_in_mempool = False
                for pending_tx in self.mempool:
                    if pending_tx.txid == inp['txid_referred']:
                        if 0 <= inp['output_index'] < len(pending_tx.outputs):
                            out_data = pending_tx.outputs[inp['output_index']]
                            referenced_utxo = {
                                'portion': out_data['portion'],
                                'pubKHash': out_data['pubKHash'],
                                'assetID': out_data['assetID']
                            }
                            found_in_mempool = True
                            break
                            
                if not found_in_mempool:
                    # print(f"[{self.node_id}] 거부: 아웃포인트 찾을 수 없음.")
                    return False

            # 모든 input에 대하여 모두 같은 자산인지 확인
            if target_asset_id is None:
                target_asset_id = referenced_utxo['assetID']
            elif referenced_utxo['assetID'] != target_asset_id:
                # print(f"[{self.node_id}] 무효: 자산 혼합.")
                return False

            # 서명 검증
            pubK_hash = hashing(inp['pubK'])
            if pubK_hash != referenced_utxo['pubKHash']:
                # print(f"[{self.node_id}] 무효: 공개키 해시 불일치.")
                return False

            # 서명 유효성 검증
            if not verify_sig(inp['pubK'], inp['sig'], tx.txid):
                # print(f"[{self.node_id}] 무효: 서명 검증 실패.")
                return False

            input_sum += referenced_utxo['portion']

        # Output 검증
        for out in tx.outputs:
            if out['assetID'] != target_asset_id:
                # print(f"[{self.node_id}] 무효: 자산 혼합.")
                return False

            output_sum += out['portion']

        # Input의 합과 Output의 합이 같은지 확인
        if input_sum != output_sum:
            # print(f"[{self.node_id}] 무효: 지분율 합 불일치 (In: {input_sum} != Out: {output_sum}).")
            return False

        return True

    # 상세 검증 보고서 생성 함수 
    def generate_verification_report(self, tx):
        report = []
        report.append(f"{self.node_id}: checking Tx {tx.txid}")
        
        input_sum = 0
        output_sum = 0
        target_asset_id = None
        all_checks_passed = True

        # Input 검증 Loop
        for i, inp in enumerate(tx.inputs):
            outpoint = f"{inp['txid_referred']}:{inp['output_index']}"
            
            report.append(f"\n[Input #{i}]")
            report.append(f"  Outpoint: {outpoint}")
            
            # Outpoint 미사용 여부 확인 
            ref_utxo = None
            if outpoint in self.utxo_set:
                ref_utxo = self.utxo_set[outpoint]
                report.append("  Check: UTXO인가? ... YES!")
            else:
                # 멤풀 검색
                found = False
                for p_tx in self.mempool:
                    if p_tx.txid == inp['txid_referred']:
                        if 0 <= inp['output_index'] < len(p_tx.outputs):
                            out_data = p_tx.outputs[inp['output_index']]
                            ref_utxo = {'portion': out_data['portion'], 'pubKHash': out_data['pubKHash'], 'assetID': out_data['assetID']}
                            found = True
                            break
                
                if found:
                    report.append("  Check: Outpoint가 멤풀에 존재하는가? ... YES!")
                else:
                    report.append("  Check: UTXO인가? ... NO!")
                    all_checks_passed = False
                    break

            if ref_utxo:
                # 공개키 해시 일치 확인 
                report.append(f"  Input PubKey: {inp['pubK'][:20]}...")
                calc_hash = hashing(inp['pubK'])
                if calc_hash == ref_utxo['pubKHash']:
                    report.append("  Check: 공개키 해시가 일치하는가? ... YES!")
                else:
                    report.append(f"  Check: 공개키 해시가 일치하는가? ... NO! ({calc_hash[:10]} != {ref_utxo['pubKHash'][:10]})")
                    all_checks_passed = False
                    break

                # 서명 검증 
                if verify_sig(inp['pubK'], inp['sig'], tx.txid):
                    report.append("  Check: 유효한 서명인가? ... YES!")
                else:
                    report.append("  Check: 유효한 서명인가? ... NO!")
                    all_checks_passed = False
                    break

                # 자산 ID 기준 설정
                if target_asset_id is None:
                    target_asset_id = ref_utxo['assetID']
                elif ref_utxo['assetID'] != target_asset_id:
                    all_checks_passed = False # 자산 혼합

                input_sum += ref_utxo['portion']

        # 자산 일관성 및 합계 검증
        if all_checks_passed:
            report.append("\n[Global Checks]")
        
            # 자산 ID 혼합 여부
            asset_mix_error = False
            if ref_utxo and target_asset_id:
                 # Output까지 확인
                 for out in tx.outputs:
                     if out['assetID'] != target_asset_id:
                         asset_mix_error = True
        
            if not asset_mix_error:
                report.append(f"  Check: 모든 자산이 '{target_asset_id}'인가? ... YES!")
            else:
                report.append("  Check: 모든 자산이 동일한가? ... NO!")
                all_checks_passed = False
                

            # 합계 일치 여부
            if all_checks_passed:
                for out in tx.outputs:
                    output_sum += out['portion']

                if input_sum == output_sum:
                    report.append(f"  Check: Input의 합 ({input_sum}) == Output의 합 ({output_sum})? ... YES!")
                else:
                    report.append(f"  Check: Input의 합 == Output의 합? ... NO! ({input_sum} != {output_sum})")
                    all_checks_passed = False

        # 3. 최종 판정 
        if all_checks_passed:
            report.append("\n=> 검증 결과: VALID Transaction")
        else:
            report.append("\n=> 검증 결과: INVALID Transaction")

        return "\n".join(report)

    # 트랜잭션 전파 함수
    def broadcast_transaction(self, tx, sender_id):
        msg = {
            'type': 'transaction',
            'sender': self.node_id,
            'content': tx.to_dict()
        }
        json_data = json.dumps(msg).encode('utf-8')

        # sender_id 파싱 
        sender_port = -1
        if isinstance(sender_id, str) and sender_id.startswith('F'):
            try: 
                sender_port = 5000 + int(sender_id[1:])
            except: 
                pass

        # 나한테 보낸 사람 제외하고 전송
        for peer in self.peers:
            if peer[1] != sender_port:
                threading.Thread(target = self.send_thread, args = (peer, json_data), daemon = True).start()

    # UTXO 처음부터 전체 갱신하는 함수
    def rebuild_utxo_set(self):
        self.utxo_set = {}
        for block in self.blockchain:
            self.update_utxo_set(block)

    # UTXO 갱신 함수
    def update_utxo_set(self, block):
        for tx in block.transactions:
            # Input 처리: 집합에서 제거
            if tx.inputs:
                for inp in tx.inputs:
                    op = f"{inp['txid_referred']}:{inp['output_index']}"
                    if op in self.utxo_set: 
                        del self.utxo_set[op]
        
            # Output 처리: 집합에 추가
            for idx, out in enumerate(tx.outputs):
                op = f"{tx.txid}:{idx}"
                self.utxo_set[op] = out

    # 블록체인 요청 보내는 함수
    def request_chain(self, target_id):
        msg = {'type': 'request_chain', 'sender': self.node_id}
        self.send_direct(target_id, msg)

    # 블록체인 교체 함수
    def attempt_chain_reorg(self, new_chain_data):
        # 더 긴 체인 수신 시 교체 로직
        if len(new_chain_data) <= len(self.blockchain): 
            return
        if new_chain_data[0]['block_hash'] != self.blockchain[0].block_hash: 
            return

        temp_chain = []
        try:
            for b_data in new_chain_data:
                tx_objs = [Transaction(inputs=t['inputs'], outputs=t['outputs']) for t in b_data['transactions']]
                for i, tx in enumerate(tx_objs): 
                    tx.txid = b_data['transactions'][i]['txid']
                
                blk = Block(b_data['blockHeight'], b_data['prev_hash'], tx_objs)
                blk.nonce = b_data['nonce']
                blk.merkle_root = b_data['merkle_root']
                blk.block_hash = b_data['block_hash']
                temp_chain.append(blk)
            
            # 교체 실행
            self.blockchain = temp_chain
            self.rebuild_utxo_set() 
            
            chain_txids = [t.txid for b in self.blockchain for t in b.transactions]
            self.mempool = [t for t in self.mempool if t.txid not in chain_txids]
            
            # print(f"[{self.node_id}] 블록체인 교체 완료. 높이: {self.blockchain[-1].blockHeight}")

        except Exception as e:
            print(f"[{self.node_id}] 블록체인 교체 에러: {e}")

# 제네시스 블록 정보를 불러오는 함수
def load_genesis_block():
    filename = "genesis_block.json"
    if not os.path.exists(filename):
        print(f"[Error] '{filename}' 파일을 찾을 수 없음. 'daChain.py'을 먼저 실행하시오.")
        sys.exit(1)

    with open(filename, "r") as f:
        data = json.load(f)

    tx_objects = []
    for tx_data in data['transactions']:
        tx = Transaction(inputs=tx_data['inputs'], outputs=tx_data['outputs'])
        tx.timestamp = tx_data['timestamp']
        tx.txid = tx_data['txid']
        tx_objects.append(tx)

    genesis_block = Block(
        blockHeight=data['blockHeight'], 
        prev_hash=data['prev_hash'], 
        transactions=tx_objects
    )
    genesis_block.nonce = data['nonce']
    genesis_block.merkle_root = data['merkle_root']
    genesis_block.block_hash = data['block_hash']
    
    return genesis_block

# 위상(Topology) 구성
def random_topology(nodes, threshold = 0.4): 
    n = len(nodes)      # nodes: 풀 노드 객체들의 리스트

    while True:
        # 초기화(연결 그래프가 될 때까지 재시도)
        for node in nodes:
            node.peers = []

        # 랜덤 연결
        for i in range(n):
            for j in range(i + 1, n):
                if random.random() <= threshold: # 임계값 이하이면 연결
                    # 양방향 연결 (Fi <-> Fj)
                    nodes[i].add_peer(nodes[j].host, nodes[j].port)
                    nodes[j].add_peer(nodes[i].host, nodes[i].port)

        # 연결 그래프인지 확인
        if is_connected(nodes):
            print("[System] 연결 그래프 구성 성공.")
            break
        else:
            print("[System] 연결 그래프 구성 실패. 재시도. . .")

# BFS 탐색으로 노드들이 연결 그래프인지 확인
def is_connected(nodes):
    if not nodes: 
        return True
    
    visited = set()     # 방문한 노드 목록
    queue = [0]         # F0부터 시작
    visited.add(0)

    while queue:
        curr_id = queue.pop(0)
        curr_node = nodes[curr_id]

        # 현재 노드의 이웃들을 찾아서 큐에 삽입
        for peer_host, peer_port in curr_node.peers:
            peer_id = peer_port - 5000                                  # 포트번호 = 5000 + id를 통해 id를 구함
            if peer_id not in visited and 0 <= peer_id < len(nodes):    # 해당 id를 방문하지 않았고, id가 옳은 범위의 값이면
                visited.add(peer_id)                                    # 방문한 목록에 추가
                queue.append(peer_id)                                   # 큐에 삽입

    return len(visited) == len(nodes)   # 방문한 노드 개수가 전체 노드 개수와 같으면 연결 그래프

# main 코드
if __name__ == "__main__" :
    # 터미널 입력값 처리 (권장 L값 = 10)
    if len(sys.argv) > 1:
        try:
            L = int(sys.argv[1])
        except ValueError:
            print("[Error] 정수를 입력하시오.")
    else:
        print("[Error] 사용법: py fullNodes.py <정수>")
        sys.exit(1)

    nodes = []          # 풀 노드 객체들의 리스트
    start_port = 5000   # 포트번호 5000부터 1씩 증가하여 각 풀 노드 구분

    # L개의 노드 객체 생성
    for i in range(L):
        node = FullNode(f"F{i}", start_port + i)  
        node.start_listen() 
        nodes.append(node)

    # 활성화된 노드 정보를 파일로 저장
    active_ports = [n.port for n in nodes]
    try:
        with open("node_config.json", "w") as f:
            json.dump(active_ports, f)
        print(f"[System] full 노드들의 포트번호 목록이 'node_config.json' 파일에 저장됨.")
    except Exception as e:
        print(f"[System] 파일에 포트번호 저장 실패: {e}")

    random_topology(nodes, 0.4) # 랜덤 위상 구성

    # 연결 상태 출력
    for node in nodes:
        peer_ids = [f"F{p[1] - 5000}" for p in node.peers]  # p[1] : 노드의 포트번호
        print(f"[{node.node_id}] 이웃: {peer_ids}")

    # 모든 풀 노드 채굴 시작
    for node in nodes: 
        node.start_mine() 

    # 프로그램 종료 방지
    try:
        while True: time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping nodes...")