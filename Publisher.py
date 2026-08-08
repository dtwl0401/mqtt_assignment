"""
Publisher.py
Runs on the broker VM. 
Listens on the request/# control topics, and when the Analyser sends "start" on 
'request/go', publishes a 30-second burst of messages to 
'counter/<qos>/<delay>/<message-size>' using the requested parameters.

Python: python 3.12.3
Library:paho-mqtt==2.1.0
"""

import time
import threading
import random
import paho.mqtt.client as mqtt

# ------------------------------------------------------------------------------
# Client config, Global Variables defined
# ------------------------------------------------------------------------------
# publisher is in same network location as the broker
BROKER = "localhost"
# 1883 = plain TCP. (8883 SSL/TLS, 8083/8084 websockets)
PORT = 1883
# seconds between PINGREQs when idle
KEEPALIVE = 60
# unique to run several publishers
CLIENT_ID = f"pub-{random.randint(0, 1000)}"
# MQTT v3.1.1: start with no stored session state
CLEAN_SESSION = True
# each test run lasts exactly 30s
DURATION = 30

# Topics the Analyser drives us with. request/# covers all four request topics.
REQ_ALL = "request/#"
REQ_GO = "request/go"

# ------------------------------------------------------------------------------
# Requested parameters (updated by the Analyser via the 'request/*' topics).
# ------------------------------------------------------------------------------
# default for debugging and verification
state = {
    "qos": 0,
    "delay_ms": 100,
    "msg_size": 1,
}
# TESTS PER ANAYLSER-BROKER QoS
# 0, 1, or 2
# 0 (no delay) or 100
# 1, 1000, or 4000

# Event the main thread waits on, set when a "start" arrives on request/go.
event_flag = threading.Event()


# ------------------------------------------------------------------------------
# Callback functions used
# ------------------------------------------------------------------------------
def on_connect(client, userdata, flags, reason_code, properties):
    """Client receives CONNACK from broker"""
    if reason_code == 0:
        print(f"[publisher] connected, subscribing to control topics")
        client.subscribe(REQ_ALL, qos=1)   # QoS 1 so we don't miss commands
    else:
        print(f"[publisher] connect failed: {reason_code}")


def on_message(client, userdata, msg):
    """Handle incoming control messages from Analyser.py"""
    topic = msg.topic
    payload = msg.payload.decode(errors="replace").strip()

    if topic == "request/qos":
        state["qos"] = int(payload)
    elif topic == "request/delay":
        state["delay_ms"] = int(payload)
    elif topic == "request/messagesize":
        state["msg_size"] = int(payload)
    elif topic == REQ_GO:
        if payload == "start":
            event_flag.set()

# ------------------------------------------------------------------------------
# Publish function
# ------------------------------------------------------------------------------
def publish(client):
    '''publish to broker'''
    # retrieve the fields for testing
    qos = state["qos"]
    # paho takes it in seconds 
    delay_s = state["delay_ms"] / 1000.0
    size = state["msg_size"]

    # topic to publish to
    topic = f"counter/{qos}/{state['delay_ms']}/{size}"
    value = "x" * size

    counter = 0
    end_time = time.monotonic() + DURATION

    # Loop for 30 seconds to publish
    while time.monotonic() < end_time:
        # nanosecond local time (>= ms resolution)
        timestamp = time.time_ns()
        message = f"{counter}:{timestamp}:{value}"
        client.publish(topic, message, qos=qos)
        counter += 1
        # delay value set
        if delay_s > 0:
            time.sleep(delay_s)
        else:
            # solves EC2 instance getting killed after one publish
            time.sleep(0.001)

    # # Optional: flush in-flight QoS 1/2 messages before reporting done.
    # # (paho's network thread sends queued msgs; a tiny pause helps for QoS>0.)
    # time.sleep(0.2)

    # Tell the Analyser this round is finished
    client.publish(REQ_GO, "done", qos=1)
    print(f"[publisher] burst done: topic={topic} sent={counter} qos={qos}")


# ---------------------------------------------------------------------------
# Main control loop
# ---------------------------------------------------------------------------
def main():
    # client for connecting to broker
    # default Client() uses MQTTProtocolVersion=MQTTv311
    publisher = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=CLIENT_ID,
        clean_session=CLEAN_SESSION,
    )

    # initialise client behaviour on_connect
    publisher.on_connect = on_connect
    # initialise client behaviour on_message
    publisher.on_message = on_message

    publisher.connect(BROKER, PORT, KEEPALIVE)
    # network loop runs in a background thread
    publisher.loop_start()

    try:
        while True:
            event_flag.wait()
            # based on threading class, need to clear before re-use
            event_flag.clear()
            publish(publisher)
    except KeyboardInterrupt:
        print("\n[publisher] shutting down")
    finally:
        publisher.loop_stop()
        publisher.disconnect()


if __name__ == "__main__":
    main()