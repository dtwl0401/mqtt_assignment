# latency test before and afte sending messages 
# CLT with n=54, confident average with norm dist
"""
Analyser.py

TESTS DONE:
    For every combination of:
        broker->analyser subscription QoS : 0, 1, 2   (outer loop, needs reconnect)
        publisher->broker QoS             : 0, 1, 2
        inter-message delay               : 0, 100 ms
        message size                      : 1, 1000, 4000 bytes of 'x'
    => 3 * 3 * 2 * 3 = 54 tests, each lasting 30s, total ~27 minutes.

For each test it records:
    1. mean message rate, 
    2. % loss, 
    3. % out-of-order,
    4. % duplicates, 
    5. mean & std-dev of the inter-message gap, 
    6. $SYS snapshot
Results are appended to a CSV for later tables/charts.

Python:    python 3.12.3
Libraries: matplotlib==3.10.9, 
           paho-mqtt==2.1.0, 
           pandas==3.0.3, 
           seaborn==0.13.2, 
           tqdm==4.67.3
"""

import csv
import time
import threading
import statistics
import paho.mqtt.client as mqtt
import pandas as pd
import seaborn as sns
import matplotlib.pyplot as plt
from tqdm import tqdm
import Visualise

# ------------------------------------------------------------------------------
# Analyser config, Global Variables
# ------------------------------------------------------------------------------
BROKER = "1.1.1.1" #TODO: Change to your instance of AWS EC2
PORT = 1883
KEEPALIVE_S = 60
CLIENT_ID = "analyser"

# same as Publisher,as per spec
DURATION_S = 30
# allow time for Publisher to announce it is done
DONE_TIMEOUT_S = DURATION_S + 10
# short buffer time for publishing state to recover 
GRACE_S = 0.5

# CSV of results(1 row header + 54 row data)
CSV_PATH = "results.csv"

# Test matrix
ANA_QOS_LEVELS = [0, 1, 2]
PUB_QOS_LEVELS = [0, 1, 2]
DELAYS_MS = [0, 100]
MSG_SIZES = [1, 1000, 4000]

# list of '$SYS' topics to consider
SYS_TOPICS = [
    "$SYS/broker/clients/connected",        # number of connected clients
    "$SYS/broker/heap/current",             # heap usage in bytes
    "$SYS/broker/messages/received",        # total messages received
    "$SYS/broker/publish/messages/dropped", # published messages dropped
    "$SYS/broker/messages/sent"             # total messages sent (compare to received for throughput)
]

# ------------------------------------------------------------------------------
# Per-test shared state
# ------------------------------------------------------------------------------
collecting = False
records = []                  # list of (counter, send_ts_ns, recv_ts_ns)
sys_values = {}               # latest value seen for each $SYS topic
# flag to mark start and end of test, threading efficiency
done_event = threading.Event()

# ------------------------------------------------------------------------------
# Callbacks functions used
# ------------------------------------------------------------------------------
def on_connect(client, userdata, flags, reason_code, properties):
    """Analyser receives CONNACK from broker"""
    if reason_code == 0:
        client.subscribe("request/go", qos=1)   # to get Publisher's "done"
        client.subscribe("$SYS/#", qos=0)       # broker stats
    else:
        print(f"[analyser] connect failed: {reason_code}")


def on_message(client, userdata, msg):
    """Broker sent message to Analyser"""
    topic = msg.topic

    # broker statistics
    if topic.startswith("$SYS/"):
        if topic in SYS_TOPICS:
            sys_values[topic] = msg.payload.decode(errors="replace").strip()
        return

    # publisher sent "done" signal
    if topic == "request/go":
        if msg.payload.decode(errors="replace").strip() == "done":
            done_event.set()
        return

    # current state to measure
    if collecting and topic.startswith("counter/"):
        # nanosecond time 
        received_time = time.time_ns()
        try:
            # ignore message received, only keep counter and timestamp
            counter, timestamp, _ = msg.payload.split(b":", 2)
            records.append((int(counter), int(timestamp), received_time))
        except ValueError:
            pass   # malformed payload(should not happen, in case); ignore


# ------------------------------------------------------------------------------
# Functions for analysis after one round of tests
# ------------------------------------------------------------------------------
def compute_stats(records):
    # total messages received
    total_received = len(records)
    # no result recevied, default to 0
    if total_received == 0:
        return dict(received=0, expected=0, distinct=0, rate=0.0,
                    loss_pct=100.0, OOO_pct=0.0, dup_pct=0.0,
                    mean_gap_ms=0.0, std_gap_ms=0.0)

    counters = [r[0] for r in records]
    # distinct messages received
    distinct = set(counters)
    largest_counter = max(counters)
    # total distinct messages received
    distinct_received = largest_counter + 1

    # msg_rate = number of msg / duration 
    msg_rate = total_received / DURATION_S
    # loss % = ((expected - distinct) / expected) * 100
    loss_pct = (distinct_received - len(distinct)) / distinct_received * 100.0
    # duplicate % = ((total - distinct) / total) * 100
    dup_pct = (total_received - len(distinct)) / total_received * 100.0

    # Out-of-order - previous > next
    ooo = 0
    prev = -1
    for c in counters:
        if c < prev:
            ooo += 1
        prev = c
    OOO_pct = (ooo / total_received) * 100.0

    # Inter-message gap - uses Publisher timestamp
    first_send = {}
    # keep first occurrence of each counter and its timestamp
    for (c, send_ts, _) in records:
        if c not in first_send:
            first_send[c] = send_ts
    gaps_ms = []
    for c in sorted(first_send):
        # only consider consecutive payloads
        if (c + 1) in first_send:
            # convert nanosecond timestamp to millisecond(factor of 1*10^6)
            gaps_ms.append((first_send[c + 1] - first_send[c]) / 1e6)
    # mean message gap per test
    mean_gap = statistics.mean(gaps_ms) if gaps_ms else 0.0
    # SD of inter-message-gap per test
    std_gap = statistics.pstdev(gaps_ms) if len(gaps_ms) > 1 else 0.0

    return dict(received=total_received, expected=distinct_received, distinct=len(distinct),
                rate=msg_rate, loss_pct=loss_pct, OOO_pct=OOO_pct,
                dup_pct=dup_pct, mean_gap_ms=mean_gap, std_gap_ms=std_gap)


# ------------------------------------------------------------------------------
# Run a single test with same state as Publisher
# ------------------------------------------------------------------------------
def run_test(client, A_QoS, P_QoS, delay, size, writer):
    global collecting
    # topic for test
    topic = f"counter/{P_QoS}/{delay}/{size}"

    # reset per-test state
    records.clear()
    sys_values.clear()
    done_event.clear()

    # subscribe to topic at chosen A_QoS
    client.subscribe(topic, qos=A_QoS)

    # send state to Publisher
    client.publish("request/qos", str(P_QoS), qos=1)
    client.publish("request/delay", str(delay), qos=1)
    client.publish("request/messagesize", str(size), qos=1)
    time.sleep(GRACE_S)

    # start 30s test
    collecting = True
    client.publish("request/go", "start", qos=1)

    # wait for the Publisher to publish 'done', indicate end test
    # 10 seconds buffer for broker to pass 'done' along
    if not done_event.wait(timeout=DONE_TIMEOUT_S):
        print(f"[analyser] WARNING: no 'done' for {topic} (timed out)")
    # catch trailing in-flight messages
    time.sleep(GRACE_S)
    # end 30s test
    collecting = False
    client.unsubscribe(topic)

    stats = compute_stats(list(records))
    row = {
        "A_QoS": A_QoS, 
        "P_QoS": P_QoS,
        "delay_ms": delay, 
        "msg_size": size,
        # dictionary unpacking
        **stats,
        **{t.split("/")[-2] + "_" + t.split("/")[-1]: sys_values.get(t, "")
           for t in SYS_TOPICS}
    }
    # write to CSV
    writer.writerow(row)

# ------------------------------------------------------------------------------
# Main: connect fresh per subscription-broker QoS
# ------------------------------------------------------------------------------
def make_client():
    analyser = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=CLIENT_ID,
        protocol=mqtt.MQTTv311,
        clean_session=True,
    )
    analyser.on_connect = on_connect
    analyser.on_message = on_message
    return analyser


def main():
    # "$SYS/broker/clients/connected" --> "clients_connected"
    fieldnames = (
        ["A_QoS", "P_QoS", "delay_ms", "msg_size",
         "received", "expected", "distinct", "rate",
         "loss_pct", "OOO_pct", "dup_pct", "mean_gap_ms", "std_gap_ms"]
        + [t.split("/")[-2] + "_" + t.split("/")[-1] for t in SYS_TOPICS]
    )

    # store analysis result in CSV denoted by CSV_PATH
    with open(CSV_PATH, "w", newline="") as f:
        # DictWriter type CSV writer, mapping dictionaries to output rows
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        # header for CSV
        writer.writeheader()

        # tqdm for progress bar
        with tqdm(total=54, desc="Progress", unit='tests') as pbar:
            for A_QoS in ANA_QOS_LEVELS:
                # reconnect to change Analyser-Broker QoS
                client = make_client()
                client.connect(BROKER, PORT, KEEPALIVE_S)
                client.loop_start()
                # buffer time for connecting
                time.sleep(1.0)

                # TEST LOOP
                for P_QoS in PUB_QOS_LEVELS:
                    for delay in DELAYS_MS:
                        for size in MSG_SIZES:
                            run_test(client, A_QoS, P_QoS, delay, size, writer)
                            pbar.update(1)

                # TEST FINISHED, cleanup
                client.loop_stop()
                client.disconnect()

    print(f"[analyser] analysis complete -> {CSV_PATH}")

if __name__ == "__main__":
    main()
    Visualise.visualise(CSV_PATH)