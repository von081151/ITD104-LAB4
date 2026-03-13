import threading
import time
import random
from enum import Enum

class Vote(Enum):
    COMMIT = "COMMIT"
    ABORT = "ABORT"
    UNKNOWN = "UNKNOWN"

class ThreePhaseCommitCoordinator:
    def __init__(self, participant_nodes):
        self.participants = participant_nodes
        self.votes = {}
        self.precommit_acks = {}
        self.decision = None
        self.timeout = 30

    def start_transaction(self, transaction_data):
        """Start a distributed transaction using 3PC"""
        print("Starting 3PC Transaction...")

        # Phase 1: Voting
        print("\nPhase 1: Voting Phase")
        voting_success = self.voting_phase(transaction_data)

        if not voting_success:
            print("Voting phase failed - aborting transaction")
            self.decision = Vote.ABORT
            self.send_abort_to_all()
            return self.decision

        # Phase 2: Pre-commit
        print("\nPhase 2: Pre-commit Phase")
        precommit_success = self.precommit_phase()

        if not precommit_success:
            print("Pre-commit phase failed - aborting transaction")
            self.decision = Vote.ABORT
            self.send_abort_to_all()
            return self.decision

        # Phase 3: Commit
        print("\nPhase 3: Commit Phase")
        self.decision = Vote.COMMIT
        self.commit_phase()

        return self.decision

    def voting_phase(self, transaction_data):
        """Phase 1: Ask participants if they can commit"""
        results = []
        for participant in self.participants:
            time.sleep(random.uniform(0.1, 0.3))
            # 95% chance of success for simulation
            can_commit = random.random() < 0.95 
            vote = Vote.COMMIT if can_commit else Vote.ABORT
            self.votes[participant] = vote
            results.append(can_commit)
            print(f"Participant {participant} voted: {vote.value}")
        
        return all(results)

    def precommit_phase(self):
        """Phase 2: Send PREPARE_TO_COMMIT messages"""
        print("Sending PREPARE_TO_COMMIT to all participants")
        threads = []
        results = []

        def send_precommit(participant):
            try:
                time.sleep(random.uniform(0.1, 0.3))
                # Check if participant is still available
                if random.random() > 0.1:  # 90% success rate
                    self.precommit_acks[participant] = True
                    results.append(True)
                    print(f"Participant {participant} ready for commit (ACK)")
                else:
                    results.append(False)
                    print(f"Participant {participant} failed in pre-commit")
            except Exception as e:
                print(f"Error in pre-commit with {participant}: {e}")
                results.append(False)

        # Send pre-commit requests
        for participant in self.participants:
            if self.votes.get(participant) == Vote.COMMIT:
                thread = threading.Thread(target=send_precommit, args=(participant,))
                threads.append(thread)
                thread.start()

        # Wait for responses
        for thread in threads:
            thread.join(timeout=self.timeout)

        return all(results) and len(results) == len([
            p for p in self.participants 
            if self.votes.get(p) == Vote.COMMIT
        ])

    def commit_phase(self):
        """Phase 3: Send final COMMIT messages"""
        print("Sending GLOBAL_COMMIT to all participants")
        for participant in self.participants:
            time.sleep(0.1)
            print(f"Participant {participant} committed successfully.")

    def send_abort_to_all(self):
        """Send ABORT to all participants"""
        print("Sending GLOBAL_ABORT to all participants")
        for participant in self.participants:
            time.sleep(0.1)
            print(f"Participant {participant} aborted.")


if __name__ == "__main__":
    coordinator = ThreePhaseCommitCoordinator(['Node1', 'Node2', 'Node3'])
    transaction_data = {'type': 'fund_transfer', 'amount': 1000}
    
    result = coordinator.start_transaction(transaction_data)
    print(f"\nFinal Transaction Result: {result.value}\n")

    # Compare 2PC vs 3PC
    print("=== 2PC vs 3PC Comparison ===")
    print("2PC Characteristics:")
    print("- 2 Phases: Voting, Decision")
    print("- Blocking if coordinator fails")
    print("- Simpler implementation")
    print("- Used in reliable networks")
    
    print("\n3PC Characteristics:")
    print("- 3 Phases: Voting, Pre-commit, Commit")
    print("- Non-blocking (can recover from coordinator failure)")
    print("- More messages, higher overhead")
    print("- Used in unreliable networks")