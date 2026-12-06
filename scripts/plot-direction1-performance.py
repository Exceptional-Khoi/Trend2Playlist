#!/usr/bin/env python3
"""Plot observed Direction 1 measurements from the isolated GKE runner."""
import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('measurements', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    rows = json.loads(args.measurements.read_text(encoding='utf8'))
    if not rows or any(row['acked_events'] != row['reconciled_events'] for row in rows):
        raise ValueError('Chart requires measured, reconciled workload samples')
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    rates = [row['target_events_s'] for row in rows]
    achieved = [row['producer_events_s'] for row in rows]
    latencies = [row['api_latency_ms']['p95'] for row in rows]
    figure, axes = plt.subplots(1, 2, figsize=(10, 4), layout='constrained')
    axes[0].plot(rates, rates, linestyle='--', color='#666666', label='Requested pace')
    axes[0].plot(rates, achieved, marker='o', color='#155887', label='Acknowledged rate')
    axes[0].set_ylabel('Events per second')
    axes[0].legend()
    axes[1].plot(rates, latencies, marker='o', linestyle='none', color='#a63620')
    axes[1].set_ylabel('API latency P95 (ms)')
    axes[1].set_title('Five sequential API reads after each run')
    for axis in axes:
        axis.set_xlabel('Requested events per second')
        axis.set_xticks(rates)
        axis.set_ylim(bottom=0)
        axis.grid(alpha=.2)
    figure.suptitle('Trend2Playlist isolated GKE ingestion test')
    figure.savefig(args.output, dpi=180)


if __name__ == '__main__':
    main()
