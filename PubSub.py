import time
import paho.mqtt.client as mqtt

# Version 3 used
version = 3
# TCP used
transport = 'tcp'

sub_topics = ['request/go',
              'request/delay',
              'request/messagesize',
              'request/qos',
              'request/#']

def send_message(characters, size):
    timestamp = time.time_ns()
    