class DeadlockError(Exception):
    def __init__(self, tx_id: int, message: str = "Deadlock detected"):
        self.tx_id = tx_id
        super().__init__(f"{message}: Transaction {tx_id} has been chosen to rollback")
