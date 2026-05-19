import time

sub_topics = ['request/go',
              'request/delay',
              'request/messagesize',
              'request/qos',
              'request/#']

def send_message(characters, size):
    timestamp = time.time_ns()
    