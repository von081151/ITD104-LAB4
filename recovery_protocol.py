import time

class RecoveryManager:
    def __init__(self, nodes):
        self.nodes = nodes
        self.logs = {node: [] for node in nodes}
        self.checkpoints = {node: None for node in nodes}

    def write_log_entry(self, node, transaction_id, operation, data):
        """Write entry to transaction log"""
        log_entry = {
            'timestamp': time.time(),
            'transaction_id': transaction_id,
            'operation': operation,
            'data': data,
            'lsn': len(self.logs[node]) + 1  # Log Sequence Number
        }

        self.logs[node].append(log_entry)
        print(f"Node {node}: Logged {operation} for transaction {transaction_id}")

        # Write to stable storage (simulated)
        self._write_to_stable_storage(node, log_entry)

        return log_entry['lsn']

    def create_checkpoint(self, node):
        """Create a checkpoint"""
        checkpoint = {
            'timestamp': time.time(),
            'active_transactions': self._get_active_transactions(node),
            'data_state': self._capture_data_state(node),
            'last_lsn': len(self.logs[node])
        }

        self.checkpoints[node] = checkpoint
        print(f"Node {node}: ** CHECKPOINT CREATED ** at LSN {checkpoint['last_lsn']}")

        # Write checkpoint to stable storage
        self._write_checkpoint_to_disk(node, checkpoint)

    def recover_from_failure(self, failed_node):
        """Recover a failed node"""
        print(f"\nInitiating recovery for {failed_node}")

        # Analysis Phase
        print("Phase 1: Analysis")
        redo_transactions, undo_transactions = self._analyze_logs(failed_node)

        # Redo Phase
        print("\nPhase 2: Redo")
        self._redo_phase(failed_node, redo_transactions)

        # Undo Phase Rollback uncommitted transactions
        print("\nPhase 3: Undo")
        self._undo_phase(failed_node, undo_transactions)

        print(f"\n[SUCCESS] Recovery completed for {failed_node}. System restored.")

    def _analyze_logs(self, node):
        """Analyze log to determine redo and undo sets"""
        last_checkpoint = self.checkpoints.get(node)

        if not last_checkpoint:
            start_lsn = 0
        else:
            start_lsn = last_checkpoint['last_lsn']

        redo_set = set()
        undo_set = set()

        # Analyze log from the last checkpoint
        for i in range(start_lsn, len(self.logs[node])):
            entry = self.logs[node][i]
            
            if entry['operation'] == 'START':
                undo_set.add(entry['transaction_id'])
            elif entry['operation'] == 'COMMIT':
                undo_set.discard(entry['transaction_id'])
                redo_set.add(entry['transaction_id'])
            elif entry['operation'] == 'ABORT':
                undo_set.discard(entry['transaction_id'])

        print(f"  -> Found {len(redo_set)} transactions to REDO: {redo_set}")
        print(f"  -> Found {len(undo_set)} transactions to UNDO: {undo_set}")
        return redo_set, undo_set

    def _redo_phase(self, node, transactions):
        """Redo committed transactions"""
        if not transactions:
            print("  -> No transactions to redo.")
        for transaction_id in transactions:
            print(f"  -> Redoing operations for transaction {transaction_id} (applying saved changes)")

    def _undo_phase(self, node, transactions):
        """Undo uncommitted transactions"""
        if not transactions:
            print("  -> No transactions to undo.")
        for transaction_id in transactions:
            print(f"  -> Undoing operations for transaction {transaction_id} (rolling back incomplete changes)")

    def _write_to_stable_storage(self, node, log_entry):
        pass

    def _write_checkpoint_to_disk(self, node, checkpoint):
        pass

    def _get_active_transactions(self, node):
        return []

    def _capture_data_state(self, node):
        return {}


if __name__ == "__main__":
    print("--- Testing Recovery Protocol (Write-Ahead Logging) ---")
    recovery_manager = RecoveryManager(['Node1', 'Node2', 'Node3'])
    
    print("\n[Normal Operations]")
    
    # Transaction 1: Starts and Commits before the checkpoint
    recovery_manager.write_log_entry('Node1', 'T1', 'START', {'operation': 'begin'})
    recovery_manager.write_log_entry('Node1', 'T1', 'UPDATE', {'table': 'accounts', 'set': 'balance=5000'})
    recovery_manager.write_log_entry('Node1', 'T1', 'COMMIT', {})
    
    # Create a checkpoint here to save state
    recovery_manager.create_checkpoint('Node1')
    
    # Transaction 2: Commits AFTER the checkpoint (needs REDO)
    recovery_manager.write_log_entry('Node1', 'T2', 'START', {'operation': 'begin'})
    recovery_manager.write_log_entry('Node1', 'T2', 'UPDATE', {'table': 'accounts', 'set': 'balance=8000'})
    recovery_manager.write_log_entry('Node1', 'T2', 'COMMIT', {})
    
    # Transaction 3: Starts but NEVER commits (needs UNDO)
    recovery_manager.write_log_entry('Node1', 'T3', 'START', {'operation': 'begin'})
    recovery_manager.write_log_entry('Node1', 'T3', 'UPDATE', {'table': 'accounts', 'set': 'balance=1000'})
    
    # Simulate a sudden power failure
    print("\n[CRASH!] --- Simulating Node1 Power Failure ---")
    
    # Recover the node
    recovery_manager.recover_from_failure('Node1')