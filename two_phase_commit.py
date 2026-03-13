import threading
import time
import random
from enum import Enum

class Vote(Enum):
    COMMIT = "COMMIT"
    ABORT = "ABORT"
    UNKNOWN = "UNKNOWN"

class TwoPhaseCommitCoordinator:
    def __init__(self, participant_nodes):
        self.participants = participant_nodes
        self.votes = {}
        self.decision = None
        self.timeout = 30  # seconds

    def start_transaction(self, transaction_data):
        """Start a distributed transaction using 2PC"""
        print("Starting 2PC Transaction...")

        # Phase 1: Voting
        print("\nPhase 1: Voting Phase")
        all_voted = self.voting_phase(transaction_data)

        if not all_voted:
            print("Voting phase failed - aborting transaction")
            self.decision = Vote.ABORT
        else:
            # Check votes
            all_commit = all(vote == Vote.COMMIT for vote in self.votes.values())

            # Phase 2: Decision
            print("\nPhase 2: Decision Phase")
            if all_commit:
                self.decision = Vote.COMMIT
                print("All participants voted COMMIT - proceeding with GLOBAL_COMMIT")
            else:
                self.decision = Vote.ABORT
                print("Some participants voted ABORT - issuing GLOBAL_ABORT")

            self.decision_phase()

        return self.decision

    def voting_phase(self, transaction_data):
        """Send VOTE_REQUEST to all participants"""
        threads = []
        results = []

        def request_vote(participant, data):
            try:
                # Simulate network communication
                time.sleep(random.uniform(0.1, 0.5))

                # Simulate participant decision
                can_commit = self.simulate_participant_decision(participant, data)
                vote = Vote.COMMIT if can_commit else Vote.ABORT

                self.votes[participant] = vote
                results.append(True)
                print(f"Participant {participant} voted: {vote.value}")

            except Exception as e:
                print(f"Error from participant {participant}: {e}")
                self.votes[participant] = Vote.ABORT
                results.append(False)

        # Start voting in parallel
        for participant in self.participants:
            thread = threading.Thread(
                target=request_vote,
                args=(participant, transaction_data)
            )
            threads.append(thread)
            thread.start()

        # Wait for all votes
        for thread in threads:
            thread.join(timeout=self.timeout)

        return all(results) and len(results) == len(self.participants)

    def decision_phase(self):
        """Send decision to all participants"""
        print(f"\nSending {self.decision.value} to all participants")

        threads = []

        def send_decision(participant):
            try:
                # Simulate sending decision
                time.sleep(random.uniform(0.1, 0.3))
                print(f"Participant {participant} received {self.decision.value}")

                # Simulate ACK
                time.sleep(0.1)
                print(f"Participant {participant} sent ACK")

            except Exception as e:
                print(f"Error sending decision to {participant}: {e}")

        # Send decisions in parallel
        for participant in self.participants:
            thread = threading.Thread(target=send_decision, args=(participant,))
            threads.append(thread)
            thread.start()

        for thread in threads:
            thread.join()

    def simulate_participant_decision(self, participant, data):
        """Simulate participant's decision logic"""
        # Simulate various failure scenarios
        failure_chance = 0.2  # 20% chance of failure

        if random.random() < failure_chance:
            # Simulate different failure types
            failure_type = random.choice(['timeout', 'resource', 'data'])

            if failure_type == 'timeout':
                time.sleep(2)  # Simulate timeout
                raise TimeoutError(f"Participant {participant} timeout")
            elif failure_type == 'resource':
                # Simulate insufficient resources
                return False
            else:
                # Simulate data inconsistency
                return False

        # Normal case - can commit
        return True


if __name__ == "__main__":
    # Test 2PC
    coordinator = TwoPhaseCommitCoordinator(['Node1', 'Node2', 'Node3'])
    transaction_data = {
        'type': 'fund_transfer',
        'from_account': 'ACC001',
        'to_account': 'ACC002',
        'amount': 1000
    }
    
    result = coordinator.start_transaction(transaction_data)
    print(f"\nFinal Transaction Result: {result.value}")