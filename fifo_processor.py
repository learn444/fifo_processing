import asyncio
import aiohttp
import csv
from queue import Queue
from threading import Thread, Lock
from flask import Flask, jsonify

CSV_FILE = "points.csv"
MICROSERVICE_URL = "https://httpbin.org/post"
BATCH_SIZE = 50

fifo_queue = Queue()
processed_records = []
lock = Lock()
is_processing = True

def load_csv_to_fifo():
    with open(CSV_FILE, "r") as file:
        reader = csv.DictReader(file)
        for row in reader:
            fifo_queue.put(row)
    print(f"✅ Loaded {fifo_queue.qsize()} records into FIFO queue")

async def call_microservice(session, record):
    try:
        async with session.post(MICROSERVICE_URL, json=record) as response:
            result = await response.json()
            return {"record": record, "status": "success", "response": result}
    except Exception as e:
        return {"record": record, "status": "failed", "error": str(e)}

async def process_batch():
    global processed_records
    async with aiohttp.ClientSession() as session:
        tasks = []
        for _ in range(min(BATCH_SIZE, fifo_queue.qsize())):
            record = fifo_queue.get()
            tasks.append(call_microservice(session, record))
        results = await asyncio.gather(*tasks)
        with lock:
            for result in results:
                processed_records.append(result)
                fifo_queue.put(result["record"])

async def start_processing():
    global is_processing
    while is_processing:
        if fifo_queue.qsize() > 0:
            await process_batch()
        await asyncio.sleep(1)

def background_processor():
    asyncio.run(start_processing())

app = Flask(__name__)

@app.route("/monitor", methods=["GET"])
def monitor():
    with lock:
        return jsonify({
            "fifo_queue_size": fifo_queue.qsize(),
            "processed_count": len(processed_records),
            "last_10_processed": processed_records[-10:]
        })

def main():
    load_csv_to_fifo()
    processor_thread = Thread(target=background_processor, daemon=True)
    processor_thread.start()
    print("🚀 Monitoring service running at http://127.0.0.1:5000/monitor")
    app.run(host="127.0.0.1", port=5000)

if __name__ == "__main__":
    main()
