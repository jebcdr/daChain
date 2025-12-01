import sys          
import hashlib
import ecdsa        # 터미널에 py -m pip install ecdsa 실행 
import binascii
import json
import time

# 트랜잭션 구조
class Transaction:
    def __init__(self, inputs = None, outputs = None):  # 트랜잭션은 input 리스트 + output 리스트로 구성, 제네시스 블록 생성시엔 None
        self.inputs = inputs if inputs else []   
        self.outputs = outputs if outputs else [] 
        self.timestamp = time.time()                    # 트랜잭션 구분을 위한 타임스탬프
        self.txid = self.calculate_txid()               # txid는 트랜잭션의 해시값

    # 트랜잭션 내용 전체를 해싱하여 txid 생성
    def calculate_txid(self):
        # input 리스트를 순회하면서, 각 input 딕셔너리에서 'sig' 키만 뺀 복사본을 생성
        inputs_without_sig = []
        for input in self.inputs:
            clean_input = {k: v for k, v in input.items() if k != 'sig'} # 키가 'sig'가 아닌 것만 남김
            inputs_without_sig.append(clean_input)

        # 서명이 제거된 inputs 데이터를 이용해 txid 생성
        tx_content = json.dumps({
            "inputs": inputs_without_sig,
            "outputs": self.outputs,
            "timestamp": self.timestamp
        }, sort_keys = True)    # 알파벳 순으로 정렬하여 데이터의 순서 동일 보장

        return hashing(tx_content)
    
    # txid에 서명
    def sign_input(self, input_index, wallet):
        sig_hex = wallet.sign_data(self.txid)   # 지갑에 서명 요청
        self.inputs[input_index]['sig'] = sig_hex
        self.inputs[input_index]['pubK'] = wallet.get_pubK_hex()

    # 파이썬 객체를 전송 가능한 딕셔너리 형태로 변환
    def to_dict(self):
        return {
            "txid": self.txid,
            "inputs": self.inputs,
            "outputs": self.outputs,
            "timestamp": self.timestamp
        }

# UTXO 구조
class UTXO:
    def __init__(self, txid, index, portion, assetID):
        self.txid = txid            # 어느 트랜잭션에서 나왔는지
        self.index = index          # 그 트랜잭션의 몇 번째 Output인지
        self.portion = portion      # 지분율이 얼마인지
        self.assetID = assetID      # 자산 식별자

    # 파이썬 객체를 전송 가능한 딕셔너리 형태로 변환
    def to_dict(self):
        return {
            "txid": self.txid,
            "index": self.index,
            "portion": self.portion,
            "assetID": self.assetID
        }

# 블록 구조
class Block:
    def __init__(self, blockHeight, prev_hash, transactions):
        self.blockHeight = blockHeight                  # 블록 높이
        self.prev_hash = prev_hash                      # 이전 블록 해시
        self.nonce = 0                                  # 초기 nonce값
        self.transactions = transactions                # 블록에 포함된 트랜잭션들
        self.merkle_root = self.calculate_merkle_root() # 머클 루트
        self.block_hash = self.calculate_block_hash()   # 블록(헤더) 해시

    # 머클 루트 계산  
    def calculate_merkle_root(self):
        # 트랜잭션들의 해시 리스트 추출
        tx_hashes = [tx.txid for tx in self.transactions]
        if not tx_hashes: 
            return hashing("")
        
        # 리스트 크기를 2의 n승으로 맞추기
        count = len(tx_hashes)
        next_power_of_2 = 1
        while next_power_of_2 < count:
            next_power_of_2 *= 2
        
        # 부족한 개수만큼 더미 노드 채우기
        dummy_node = "0" * 64  
        while len(tx_hashes) < next_power_of_2:
            tx_hashes.append(dummy_node)

        # 머클 트리 계산
        while len(tx_hashes) > 1:
            new_level = []  # 해시 계산 진행 중인 레벨의 윗 레벨의 해시값 리스트

            # 두 트랜잭션씩 합쳐서 해싱
            for i in range(0, len(tx_hashes), 2):
                left = tx_hashes[i]
                right = tx_hashes[i + 1]
                combined = left + right
                new_level.append(hashing(combined))

            tx_hashes = new_level

        return tx_hashes[0] # 루트만 남으면 반환 
            
    # 헤더 내용만 해싱하여 블록 해시 생성
    def calculate_block_hash(self):
        header = str(self.blockHeight) + str(self.prev_hash) + str(self.nonce) + str(self.merkle_root)
        return hashing(header)

    # 파이썬 객체를 전송 가능한 딕셔너리 형태로 변환
    def to_dict(self):
        return {
            "blockHeight": self.blockHeight,
            "prev_hash": self.prev_hash,
            "nonce": self.nonce,
            "merkle_root": self.merkle_root,
            "block_hash": self.block_hash,
            "transactions": [tx.to_dict() for tx in self.transactions]
        }
    
# 지갑 클래스 (키 생성/서명 관련 담당)
class Wallet:
    def __init__(self, private_key_hex = None): # 개인키를 입력 받으면 그걸로 복구, 없으면 새로 생성
        if private_key_hex:
            private_key_bytes = binascii.unhexlify(private_key_hex)
            self.private_key = ecdsa.SigningKey.from_string(private_key_bytes, curve = ecdsa.SECP256k1)   
        else:
            self.private_key = ecdsa.SigningKey.generate(curve=ecdsa.SECP256k1)                         # 개인키 생성 함수

        self.public_key = self.private_key.get_verifying_key()                                          # 공개키 생성 함수

    # 사용자가 사용할 개인키를 저장하기 위해 Hex 문자열로 내보내는 함수
    def get_private_key_hex(self):
        return binascii.hexlify(self.private_key.to_string()).decode()

    # 공개키를 JSON에 담기 위한 Hex 문자열로 변환
    def get_pubK_hex(self):
        return binascii.hexlify(self.public_key.to_string()).decode()
    
    # Output에 저장될 공개키 해시값 (주소 역할)
    def get_pubKHash(self):
        pub_hex = self.get_pubK_hex()
        return hashing(pub_hex)
    
    # 데이터에 서명
    def sign_data(self, data_string):
        signature = self.private_key.sign(data_string.encode())
        return binascii.hexlify(signature).decode()

# SHA-256 해시 함수
def hashing(data_string):
    return hashlib.sha256(data_string.encode('utf-8')).hexdigest()

# 서명 검증 함수
def verify_sig(pubK_hex, sig_hex, data_string):
    try:
        pubK_bytes = binascii.unhexlify(pubK_hex)                                           # 문자열을 다시 기계어로 변환
        sig_bytes = binascii.unhexlify(sig_hex)
        verify_key = ecdsa.VerifyingKey.from_string(pubK_bytes, curve = ecdsa.SECP256k1)    # 공개키 복원 함수
        return verify_key.verify(sig_bytes, data_string.encode())                           # 서명 검증 함수
    except:
        return False

# 제네시스 블록 생성
def create_genesis_block(N):
    # 최초 자산 소유자들의 지갑 생성
    genesis_txs = []
    genesis_wallets = [Wallet() for i in range(N)]

    # N개 디지털 자산 생성
    for i in range(N):
        # Output: <assetID>, <pubKHash>, <100>
        assetID = f"asset{i}"
        tx_output = [{
            "assetID": assetID,
            "pubKHash": genesis_wallets[i].get_pubKHash(),  # 이 지갑이 주인임
            "portion": 100
        }]

        # Input: NULL
        tx = Transaction(inputs = None, outputs = tx_output)
        genesis_txs.append(tx)

    genesis_block = Block(0, "0", genesis_txs)  # genesis block은 blockHeight 0, prevHash는 0으로 놓음
    return genesis_block, genesis_wallets

# main 코드
if __name__ == "__main__":
    # 터미널 입력값 처리 (권장 N값 = 8)
    if len(sys.argv) > 1:
        try:
            N = int(sys.argv[1])
        except ValueError:
            print("[Error] 정수를 입력하시오.")
    
    else:
        print("[Error] 사용법: py daChain.py <정수>")
        sys.exit(1)

    block0, genesis_wallets = create_genesis_block(N)   # 제네시스 블록 생성

    # 제네시스 블록 정보 파일로 저장
    with open("genesis_block.json", "w") as f:
        json.dump(block0.to_dict(), f, indent = 4)
    print("[System] 제네시스 블록 정보가 'genesis_block.json' 파일에 저장됨.")

    # 신규 참여자(N명) 추가 생성 및 전체 키 저장
    new_participants = [Wallet() for _ in range(N)] 
    all_wallets = genesis_wallets + new_participants                # 전체 지갑 리스트 합치기 (최초 보유자 + 신규 참여자)
    all_keys_hex = [w.get_private_key_hex() for w in all_wallets]   # 모든 지갑의 개인키 추출
    with open("all_user_keys.json", "w") as f:                      # 하나의 파일에 전체 참여자의 개인키 저장
        json.dump(all_keys_hex, f, indent = 4)
        
    print(f"[System] 총 {len(all_wallets)}개의 키가 'all_user_keys.json' 파일에 저장됨.")