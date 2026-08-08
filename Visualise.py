import pandas as pd
import seaborn as sns
import matplotlib.pyplot as plt
import sys

def visualise(CSV_PATH):
    # load CSV as pandas' dataframe
    df = pd.read_csv(CSV_PATH)

    # 1. Filter by delay -  core stress test metric
    df_0ms = df[df['delay_ms'] == 0].copy()
    df_100ms = df[df['delay_ms'] == 100].copy()

    # 2. Filter by A_QoS - check P_QoS vs A_QoS with msg size and delay
    df0_A_QoS_0 = df_0ms[df_0ms['A_QoS'] == 0].copy()
    df0_A_QoS_1 = df_0ms[df_0ms['A_QoS'] == 1].copy()
    df0_A_QoS_2 = df_0ms[df_0ms['A_QoS'] == 2].copy()
    df1_A_QoS_0 = df_100ms[df_100ms['A_QoS'] == 0].copy()
    df1_A_QoS_1 = df_100ms[df_100ms['A_QoS'] == 1].copy()
    df1_A_QoS_2 = df_100ms[df_100ms['A_QoS'] == 2].copy()

    # 3. convert labels to strings so libraries don't treat it as a numerical range
    df0_A_QoS_0['P_QoS'] = df0_A_QoS_0['P_QoS'].astype(str)
    df0_A_QoS_1['P_QoS'] = df0_A_QoS_1['P_QoS'].astype(str)
    df0_A_QoS_2['P_QoS'] = df0_A_QoS_2['P_QoS'].astype(str)
    df1_A_QoS_0['P_QoS'] = df1_A_QoS_0['P_QoS'].astype(str)
    df1_A_QoS_1['P_QoS'] = df1_A_QoS_1['P_QoS'].astype(str)
    df1_A_QoS_2['P_QoS'] = df1_A_QoS_2['P_QoS'].astype(str)

    # draw based on each A_QoS and P_QoS combination, x=msg_size, y=loss %
    drawer(df0_A_QoS_0, 0, 0)
    drawer(df0_A_QoS_1, 1, 0)
    drawer(df0_A_QoS_2, 2, 0)
    drawer(df1_A_QoS_0, 0, 100)
    drawer(df1_A_QoS_1, 1, 100) # TBC
    drawer(df1_A_QoS_2, 2, 100)

def drawer(dataframe, aqos, delay):
    # colour palette feature
    custom_palette = {'0': '#e41a1c', '1': '#377eb8', '2': '#4daf4a'}
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 8))
    fig.suptitle(f'MQTT Performance @ A-QoS = {aqos} & delay = {delay}ms', 
                 fontsize=15, fontweight='bold')

    # Left Panel: Loss
    sns.lineplot(data=dataframe, x='msg_size', y='loss_pct', hue='P_QoS', 
                 marker='o', ax=ax1, palette=custom_palette)
    ax1.set_title("Message Size vs Loss (%)")
    ax1.set_ylabel('Loss Percentage (%)')
    ax1.set_xlabel('Message Size (Bytes)')
    ax1.set_xticks([1, 1000, 4000])
    ax1.grid(True, linestyle='--', alpha=0.5)

    # Right Panel: Throughput (Messages Per Second)
    sns.lineplot(data=dataframe, x='msg_size', y='rate', hue='P_QoS', 
                 marker='o', ax=ax2, palette=custom_palette)
    ax2.set_title("Throughput (msgs/sec) vs Payload Size")
    ax2.set_ylabel('Messages per Second (Rate)')
    ax2.set_xlabel('Message Size (Bytes)')
    ax2.set_xticks([1, 1000, 4000])
    ax2.grid(True, linestyle='--', alpha=0.5)

    plt.tight_layout()
    plt.savefig(f'A_QoS_{aqos}_delay_{delay}ms.png', dpi=600)
    print(f"Saved Analyser-Broker QoS{aqos} with delay {delay}ms.png")

if __name__ == "__main__":
    CSV_PATH = sys.argv[1]
    visualise(CSV_PATH)