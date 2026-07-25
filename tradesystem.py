import hashlib
import json
import random
import sqlite3
import time
import uuid
from pathlib import Path


# Timeout/lost-response ke before/after-broker variants real network uncertainty dikhate hain.
CASES = ["success", "failure", "timeout_before_broker", "timeout_after_broker_confirmed",
         "lost_response_before_broker", "lost_response_after_broker_confirmed", "ambigious_data"]


class MockBroker:
    """Broker aur client dono sides ko safely simulate karta hai."""

    def __init__(self):
        folder = Path(__file__).parent
        self.file = folder / "order_store.json"          # Client ko confirmed orders yahan dikhte hain.
        self.broker_file = folder / "broker_order_store.json"  # Broker ka own confirmed ledger.
        self.idempotency_file = folder / "idempotency_store.db"
        self.orders, self.order_index = self.load_json(self.file)
        self.broker_orders, self.broker_index = self.load_json(self.broker_file)
        self.pending, self.states = {}, {}
        self.setup_idempotency_store()

    # JSON missing/invalid ho to blank store return karo.
    @staticmethod
    def load_json(file):
        try:
            with file.open(encoding="utf-8") as stream:
                data = json.load(stream)
        except (FileNotFoundError, json.JSONDecodeError):
            data = {}
        return data.get("orderdetails", {}), data.get("order_index", {})

    # Client ya broker ke order maps ko same JSON format mein save karo.
    @staticmethod
    def save_json(file, orders, order_index):
        with file.open("w", encoding="utf-8") as stream:
            json.dump({"orderdetails": orders, "order_index": order_index}, stream,
                      separators=(",", ":"), sort_keys=True)

    # SQLite primary key same client request ko do baar process hone se rokta hai.
    def setup_idempotency_store(self):
        with sqlite3.connect(self.idempotency_file) as db:
            db.execute("CREATE TABLE IF NOT EXISTS idempotency (client_id TEXT PRIMARY KEY, order_id TEXT)")

    def reserve_client_id(self, client_id):
        with sqlite3.connect(self.idempotency_file) as db:
            try:
                db.execute("INSERT INTO idempotency VALUES (?, NULL)", (client_id,))
                return True, None
            except sqlite3.IntegrityError:
                row = db.execute("SELECT order_id FROM idempotency WHERE client_id = ?", (client_id,)).fetchone()
                return False, row[0]

    def complete_client_id(self, client_id, order_id):
        with sqlite3.connect(self.idempotency_file) as db:
            db.execute("UPDATE idempotency SET order_id = ? WHERE client_id = ?", (order_id, client_id))

    def release_client_id(self, client_id):
        with sqlite3.connect(self.idempotency_file) as db:
            db.execute("DELETE FROM idempotency WHERE client_id = ? AND order_id IS NULL", (client_id,))

    @staticmethod
    def new_client_order_id():
        return uuid.uuid4().hex

    @staticmethod
    def order_id(client_order_id):
        return hashlib.sha256(client_order_id.encode()).hexdigest()[:16]

    @staticmethod
    def duplicate(order_id):
        return {"message": "order already placed", "orderid": order_id, "retry": "no"}

    # Broker sirf confirmed order ko apne JSON ledger mein save karta hai.
    def broker_confirm(self, order, client_order_id):
        if client_order_id in self.broker_index:
            order_id = self.broker_index[client_order_id]
            return {"status": "confirmed", **self.broker_orders[order_id]}
        order_id = self.order_id(client_order_id)
        confirmed = {"orderid": order_id, "orderdetails": order, "broker_state": "confirmed"}
        self.broker_orders[order_id] = confirmed
        self.broker_index[client_order_id] = order_id
        self.save_json(self.broker_file, self.broker_orders, self.broker_index)
        return {"status": "confirmed", **confirmed}

    # Retry ke pehle broker ledger se confirmation recover karo; naya placement mat bhejo.
    def broker_status(self, client_order_id):
        order_id = self.broker_index.get(client_order_id)
        return {"status": "confirmed", **self.broker_orders[order_id]} if order_id else {"status": "not_found"}

    # Client order store sirf broker ka confirmed JSON milne par update hota hai.
    def save_confirmed_order(self, client_order_id, response):
        if response.get("status") != "confirmed" or "orderid" not in response:
            return None
        order_id = response["orderid"]
        self.orders[order_id] = {"orderid": order_id, "orderdetails": response["orderdetails"]}
        self.order_index[client_order_id] = order_id
        self.states[order_id] = "placed"
        self.pending.pop(client_order_id, None)
        self.complete_client_id(client_order_id, order_id)
        self.save_json(self.file, self.orders, self.order_index)
        return order_id

    # Fake network: kuch cases broker tak nahi pahunchte, kuch broker confirm ke baad response lose karte hain.
    def call_api(self, order, client_order_id, behaviour, timeout_seconds=5):
        if behaviour == "timeout_before_broker":
            time.sleep(timeout_seconds)
            raise TimeoutError("timed out before broker confirmation")
        if behaviour == "timeout_after_broker_confirmed":
            self.broker_confirm(order, client_order_id)
            time.sleep(timeout_seconds)
            raise TimeoutError("broker confirmed but client timed out")
        if behaviour == "lost_response_before_broker":
            raise ConnectionError("connection lost before broker confirmation")
        if behaviour == "lost_response_after_broker_confirmed":
            self.broker_confirm(order, client_order_id)
            raise ConnectionError("broker confirmed but response was lost")
        if behaviour == "ambigious_data":
            return {"status": "unknown", "raw_data": random.randint(1000, 9999)}
        if behaviour == "failure":
            return {"status": "failure", "reason": "broker rejected order"}
        return self.broker_confirm(order, client_order_id)  # Success = confirmed broker JSON.

    def place_order(self, order, client_order_id=None):
        client_order_id = client_order_id or self.new_client_order_id()
        behaviour = random.choice(CASES)
        reserved, saved_order_id = self.reserve_client_id(client_order_id)
        if not reserved:
            result = self.duplicate(saved_order_id) if saved_order_id else {
                "message": "broker confirmation is unresolved; placing again is risky", "retry": "risky"}
            return {"selected_case": behaviour, **result}

        self.pending[client_order_id] = order
        try:
            broker_response = self.call_api(order, client_order_id, behaviour)
        except TimeoutError as error:
            self.states[client_order_id] = "timeout_confirmation_unknown"
            return {"selected_case": behaviour, "message": str(error), "retry": "risky"}
        except ConnectionError as error:
            self.states[client_order_id] = "lost_response_confirmation_unknown"
            return {"selected_case": behaviour, "message": str(error), "retry": "risky"}

        if broker_response["status"] == "confirmed":
            order_id = self.save_confirmed_order(client_order_id, broker_response)
            return {"selected_case": behaviour, "message": "order placed successfully",
                    "orderid": order_id, "order_state": "placed", "retry": "no"}
        if broker_response["status"] == "failure":
            self.pending.pop(client_order_id, None)
            self.release_client_id(client_order_id)
            return {"selected_case": behaviour, "message": "broker rejected order; safe to retry", "retry": "safe"}
        self.states[client_order_id] = "ambiguous_confirmation_unknown"
        return {"selected_case": behaviour, "message": "broker response is ambiguous; retry is risky", "retry": "risky"}

    # Same ID par pehle broker status check karo; unknown case mein fresh placement nahi bhejte.
    def retry_order(self, order, client_order_id):
        response = self.broker_status(client_order_id)
        if response["status"] == "confirmed":
            order_id = self.save_confirmed_order(client_order_id, response)
            return {"selected_case": "broker_status_check", "message": "broker confirmation recovered",
                    "orderid": order_id, "order_state": "placed", "retry": "no"}
        return {"selected_case": "broker_status_check", "message": "broker has not confirmed the order; placing again is risky", "retry": "risky"}

    def get_order_status(self, order_id):
        if order_id not in self.orders:
            return {"message": "order not found, please check the request id"}
        order = self.orders[order_id]
        return {"message": "order status retrieved successfully", "orderid": order["orderid"],
                "orderdetails": order["orderdetails"], "order_state": self.states.get(order_id, "not_available_in_store")}


mockbroker = MockBroker


def main():
    broker = MockBroker()
    order = {"symbol": "AAPL", "quantity": 50, "price": 150}
    client_order_id = broker.new_client_order_id()
    print({"client_order_id": client_order_id, **broker.place_order(order, client_order_id)})


if __name__ == "__main__":
    main()
