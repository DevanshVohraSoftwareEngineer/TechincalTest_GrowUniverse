import hashlib
import json
import random
import sqlite3
import time
import uuid
from pathlib import Path


# Broker ke possible results; random mode inme se ek choose karta hai.
CASES = ["success", "failure", "timeout", "lost response", "ambigious data"]


# mock broker class: success order file mein save karta hai, baaki retry bolte hain.
class MockBroker:
    #demo ke liye mock broker
    # new broker class aur memory/file wali order lists ready kari.
    def __init__(self):
        self.file = Path(__file__).with_name("order_store.json")
        self.idempotency_file = Path(__file__).with_name("idempotency_store.db")
        self.orders, self.order_index = {}, {}
        self.pending, self.states = {}, {}
        self.load()
        self.setup_idempotency_store()


    # Purane successful orders JSON file se wapas memory mein lao.
    def load(self):
        if not self.file.exists():
            return
        try:
            with self.file.open(encoding="utf-8") as stream:
                saved = json.load(stream)
        except json.JSONDecodeError:
            return  # Empty/corrupt demo store ko blank store ki tarah treat karo.
        self.orders = saved.get("orderdetails", {})
        self.order_index = saved.get("order_index", {})


    # Sirf successful orders ko JSON file mein permanently save karo.
    def save(self):
        with self.file.open("w", encoding="utf-8") as stream:
            json.dump({"orderdetails": self.orders, "order_index": self.order_index}, stream, separators=(",", ":"), sort_keys=True)

    # SQLite unique key real database jaisa atomic duplicate prevention deta hai.
    def setup_idempotency_store(self):
        with sqlite3.connect(self.idempotency_file) as db:
            db.execute("CREATE TABLE IF NOT EXISTS idempotency (client_id TEXT PRIMARY KEY, order_id TEXT)")

    # Client ID ko transaction mein reserve karo; same ID sirf ek request ko mil sakti hai.
    def reserve_client_id(self, client_id):
        with sqlite3.connect(self.idempotency_file) as db:

            try:
                db.execute("INSERT INTO idempotency VALUES (?, NULL)", (client_id,))
                return True, None
            except sqlite3.IntegrityError:
                row = db.execute("SELECT order_id FROM idempotency WHERE client_id = ?", (client_id,)).fetchone()
                return False, row[0]


    # Successful broker result ko permanently client ID se link karo.
    def complete_client_id(self, client_id, order_id):
        with sqlite3.connect(self.idempotency_file) as db:
            db.execute("UPDATE idempotency SET order_id = ? WHERE client_id = ?", (order_id, client_id))

    # Mock mein failed/timeout call order place nahi karti, isliye safe retry ke liye reserve hatao.
    def release_client_id(self, client_id):
        with sqlite3.connect(self.idempotency_file) as db:
            db.execute("DELETE FROM idempotency WHERE client_id = ? AND order_id IS NULL", (client_id,))


    # Har user action ke liye unique client_order_id banao; retry mein same ID use hogi.
    @staticmethod
    def new_client_order_id():
        return uuid.uuid4().hex
    

    # Order data se chhota unique-looking ID banao.
    def order_id(self, client_order_id):
        return hashlib.sha256(client_order_id.encode()).hexdigest()[:16]
    

    # Duplicate order ke liye ek common response banao
    @staticmethod
    def duplicate(order_id):
        return {"message": "order already placed", "orderid": order_id, "retry": "no"}

    # Network delay ke saath fake API response banao; real API call nahi hoti.
    def call_api(self, behaviour, timeout_seconds=5):

        # REAL API: behaviour/random ko hatao aur requests.post(URL, json=order,
        # headers={"Authorization": "Bearer <token>"}, timeout=5) use karo.
        
        delay = timeout_seconds + 5 if behaviour == "timeout" else random.uniform(1, 5)
        time.sleep(min(delay, timeout_seconds))  # REAL API mein requests khud wait karega.
        
        if delay > timeout_seconds:
            # REAL API: requests.exceptions.Timeout ko yahan handle karo.
            raise TimeoutError("API request timed out")
        
        if behaviour == "lost response":
            # REAL API: ConnectionError/HTTP connection failure ko yahan handle karo.
            raise ConnectionError("Broker response lost")
        
        if behaviour == "ambigious data":
            # REAL API: response JSON mein missing/unknown status validate karo.
            return {"status": "unknown", "raw_data": random.randint(1000, 9999)}
        
        # REAL API: return response.json() aur uska status field use karo.
        return {"status": behaviour, "request_id": random.randint(10000, 99999)}

    # Order place karo aur selected broker result ke hisaab se response do.
    def place_order(self, order, client_order_id=None):
        client_order_id = client_order_id or self.new_client_order_id()
        # REAL API: is client_order_id ko Idempotency-Key header mein bhejo; retry mein same ID use karo.
        behaviour = random.choice(CASES)  # Mock broker khud ek random API case choose karta hai.

        # SQLite transaction same ID ko ek hi request ke liye reserve karti hai.
        reserved, saved_order_id = self.reserve_client_id(client_order_id)
        if not reserved:
            result = self.duplicate(saved_order_id) if saved_order_id else {"message": "order is already processing", "retry": "no"}
            return {"selected_case": behaviour, **result}

        # Abhi process mein hai; success ke baad pending list se hat jayega.
        self.pending[client_order_id] = order
        try:
            # REAL API: self.call_api ki jagah broker ka authenticated place-order request bhejo.
            api_response = self.call_api(behaviour)
        except TimeoutError:
            # REAL API: same idempotency key ke saath GET order/status endpoint se confirm karo.
            # Confirmation ke bina retry par naya key mat banao, warna double trade ho sakta hai.
            self.states[client_order_id] = "timeout_pending_confirmation"
            self.release_client_id(client_order_id)  # Mock API ne order nahi banaya, isliye safe retry allow karo.
            return {"selected_case": behaviour, "message": "order not placed yet: API timeout", "retry": "safe"}
        except ConnectionError:
            # REAL API: retry se pehle order-status endpoint check karo, direct new order mat bhejo.
            self.states[client_order_id] = "placed_response_lost"
            self.release_client_id(client_order_id)
            return {"selected_case": behaviour, "message": "order not placed yet: broker response lost", "retry": "safe"}

        if api_response["status"] == "success":
            # REAL API: broker response ka order_id lo; locally hash se ID mat banao.
            order_id = self.order_id(client_order_id)
            self.orders[order_id] = {"orderid": order_id, "orderdetails": order}
            self.order_index[client_order_id] = order_id
            self.states[order_id] = "placed"
            self.pending.pop(client_order_id, None)
            self.complete_client_id(client_order_id, order_id)
            # REAL API: local JSON ki jagah database mein order aur broker ID save karo.
            self.save()
            return {"selected_case": behaviour, "message": "order placed successfully", "orderid": order_id, "order_state": "placed", "retry": "no"}
        
        if api_response["status"] == "failure":
            # REAL API: HTTP status aur broker error code/message user ko safely return karo.
            self.pending.pop(client_order_id, None)
            self.release_client_id(client_order_id)
            return {"selected_case": behaviour, "message": "order placement failed safe retry again", "retry": "safe"}
        # Ambiguous data par pending order hatao aur safe retry bolo.
        self.pending.pop(client_order_id, None)
        self.release_client_id(client_order_id)
        return {"selected_case": behaviour, "message": "order not placed yet: ambigious API data", "retry": "safe"}
    

    # Retry mein naya ID mat banao; pehle request wala client_order_id hi reuse karo.
    def retry_order(self, order, client_order_id):
        return self.place_order(order, client_order_id)


    # Given ID ka saved order aur uski current state dikhao.
    def get_order_status(self, order_id):
        # REAL API: yahan broker ka GET /orders/{order_id} endpoint call hoga.
        if order_id not in self.orders:
            return {"message": "order not found, please check the request id"}
        order = self.orders[order_id]
        return {"message": "order status retrieved successfully", "orderid": order["orderid"], "orderdetails": order["orderdetails"], "order_state": self.states.get(order_id, "not_available_in_store")}
    

# Original class name use karne wale code ke saath compatibility.
mockbroker = MockBroker

# Sample order ko broker ko bhejo aur result print karo.
def main():
    broker = MockBroker()
    order = {"symbol": "AAPL", "quantity": 650, "price": 150}
    client_order_id = broker.new_client_order_id()  # Ek user action ke liye yeh ID kabhi change nahi hogi.
    attempt = 1
    while True:
        result = broker.place_order(order, client_order_id) if attempt == 1 else broker.retry_order(order, client_order_id)
        print({"attempt": attempt, "client_order_id": client_order_id, **result})
        if "orderid" in result:  # Success ya existing successful order mil gaya.
            break
        attempt += 1  # Non-success ke baad same ID ke saath retry karo.


# File directly run hone par hi main() chalao; import par nahi.
if __name__ == "__main__":
    main()
