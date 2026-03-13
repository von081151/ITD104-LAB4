class DistributedLockManager:
    def __init__(self, nodes):
        self.nodes = nodes
        self.locks = {}  # resource_id -> {node: lock_type}
        self.wait_queue = {}  # resource_id -> list of waiting transactions

    def acquire_lock(self, transaction_id, resource_id, lock_type, node):
        """Attempt to acquire a distributed lock"""
        if resource_id not in self.locks:
            # No existing lock, grant immediately
            self.locks[resource_id] = {node: lock_type}
            print(f"Transaction {transaction_id} acquired {lock_type} lock on {resource_id} at {node}")
            return True

        existing_locks = self.locks[resource_id]

        # Check for conflicts
        if self._check_conflict(existing_locks, lock_type, node):
            # Conflict detected, add to wait queue
            self.wait_queue.setdefault(resource_id, []).append({
                'transaction_id': transaction_id,
                'lock_type': lock_type,
                'node': node
            })
            print(f"Transaction {transaction_id} WAITING for {lock_type} lock on {resource_id}")
            return False
        else:
            # No conflict, grant lock
            existing_locks[node] = lock_type
            print(f"Transaction {transaction_id} acquired {lock_type} lock on {resource_id} at {node}")
            return True

    def release_lock(self, transaction_id, resource_id, node):
        """Release a distributed lock"""
        if resource_id in self.locks and node in self.locks[resource_id]:
            del self.locks[resource_id][node]
            
            # If no more locks on this resource, clean up
            if not self.locks[resource_id]:
                del self.locks[resource_id]
                
            print(f"Transaction {transaction_id} RELEASED lock on {resource_id} at {node}")
            
            # Check wait queue to see if someone else can get the lock now
            self._grant_waiting_locks(resource_id)
            return True
            
        return False

    def _check_conflict(self, existing_locks, requested_lock, requesting_node):
        """Check for lock conflicts"""
        # Conflict matrix: READ blocks WRITE; WRITE blocks READ and WRITE
        conflict_matrix = {
            'READ': ['WRITE'],
            'WRITE': ['READ', 'WRITE']
        }
        
        for node, lock_type in existing_locks.items():
            if node != requesting_node:  # Only check cross-node conflicts
                if requested_lock in conflict_matrix.get(lock_type, []):
                    return True
        return False

    def _grant_waiting_locks(self, resource_id):
        """Grant locks to waiting transactions"""
        if resource_id in self.wait_queue and self.wait_queue[resource_id]:
            waiting = self.wait_queue[resource_id].pop(0)
            
            # Try to grant lock
            if self.acquire_lock(
                waiting['transaction_id'], 
                resource_id, 
                waiting['lock_type'], 
                waiting['node']
            ):
                print(f"-> Granted waiting lock to transaction {waiting['transaction_id']}")

    def detect_deadlock(self):
        """Simple deadlock detection"""
        visited = set()
        
        def dfs(resource, path):
            if resource in path:
                # Deadlock detected!
                deadlock_cycle = path[path.index(resource):] + [resource]
                return deadlock_cycle
                
            if resource in visited:
                return None
                
            visited.add(resource)
            
            if resource in self.wait_queue:
                for waiting in self.wait_queue[resource]:
                    # Recursively check dependencies (using transaction_id as the next hop)
                    next_node = waiting['transaction_id']
                    result = dfs(next_node, path + [resource])
                    if result:
                        return result
            return None

        # Check for deadlocks
        for resource in list(self.locks.keys()) + list(self.wait_queue.keys()):
            cycle = dfs(resource, [])
            if cycle:
                print(f"\n[ALERT] Deadlock detected: {' -> '.join(cycle)}")
                return cycle
                
        print("\n[OK] No deadlocks detected in the system.")
        return None


if __name__ == "__main__":
    print("--- Testing Distributed Lock Manager ---")
    lock_manager = DistributedLockManager(['Node1', 'Node2', 'Node3'])
    
    # Simulate concurrent transactions
    print("\n1. T1 requests a READ lock on Account_A...")
    lock_manager.acquire_lock('T1', 'Account_A', 'READ', 'Node1')
    
    print("\n2. T2 requests a WRITE lock on Account_A (Should conflict and wait)...")
    lock_manager.acquire_lock('T2', 'Account_A', 'WRITE', 'Node2') 
    
    print("\n3. Checking for deadlocks...")
    lock_manager.detect_deadlock()
    
    print("\n4. T1 finishes and releases its READ lock (Should automatically grant T2 its WRITE lock)...")
    lock_manager.release_lock('T1', 'Account_A', 'Node1')