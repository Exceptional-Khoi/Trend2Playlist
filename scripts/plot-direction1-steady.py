#!/usr/bin/env python3
"""Plot repeated steady benchmark observations without dropping slow runs."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median
import sys

import matplotlib
matplotlib.use('Agg')
from matplotlib import pyplot as plt

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'tests'))
from cloud.safety import quantity


def baseline_plot(series, output):
    """Replot the earlier cold benchmark with metrics it actually measured."""
    fig,axes=plt.subplots(3,2,figsize=(11,10),layout='constrained')
    throughput,lag,batches,cpu,memory,tasks=axes.flat
    workers=[row['worker_count'] for row in series]
    throughput.plot(workers,[r['full_reconciled_rows_s'] for r in series],'o-',label='Full Kafka to HDFS')
    throughput.plot(workers,[r['producer_events_s'] for r in series],'s--',label='Producer ACK')
    throughput.set(title='Full reconciliation throughput',ylabel='Records/s',xlabel='Spark workers',xticks=workers,ylim=(0,None))
    throughput.legend()
    for r in series:
        count=r['worker_count']
        envelope=r['lag']
        start=envelope[0]['t_ms']
        lag.step([(s['t_ms']-start)/1000 for s in envelope],[s['lag'] for s in envelope],
                 where='post',label=f'{count} worker')
        timings=sorted(m['duration_ms']/1000 for m in r['progress'])
        batches.step(timings,[(i+1)/len(timings) for i in range(len(timings))],
                     where='post',label=f'{count} worker · {len(timings)} sampled')
        pods=defaultdict(list)
        for snapshot in r['pod_metrics']:
            for pod in snapshot:
                if pod['metadata'].get('labels',{}).get('app')=='spark-worker':
                    pods[pod['metadata']['name']].extend(c['usage'] for c in pod['containers'])
        for i,usage in enumerate(pods.values(),1):
            name=f'{count}w / pod {i}'
            cpu.bar(name,max(quantity(x['cpu'],'cpu')*1000 for x in usage))
            memory.bar(name,max(quantity(x['memory'])/1024**2 for x in usage))
        for i,executor in enumerate(r['topology']['executors'],1):
            tasks.bar(f'{count}w / executor {i}',executor['totalTasks'])
    lag.set(title='Kafka lag at sampled checkpoints',xlabel='Seconds',ylabel='Offsets')
    batches.set(title='Observed nonempty Spark batch durations',xlabel='Seconds',ylabel='Fraction of sampled batches')
    for panel in (lag,batches):
        panel.legend(fontsize=8)
    cpu.set(title='Peak sampled worker pod CPU',ylabel='mCPU')
    memory.set(title='Peak sampled worker pod RAM',ylabel='MiB')
    tasks.set(title='Completed tasks reported by Spark',ylabel='Tasks')
    fig.suptitle('GKE QA baseline · One cold run per worker count · Target 20 records/s')
    fig.savefig(output,dpi=145)


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument('metrics',type=Path)
    cli.add_argument('figure',type=Path)
    cli.add_argument('--baseline',action='store_true')
    args=cli.parse_args()
    series=json.loads(args.metrics.read_bytes())
    if not series:
        cli.error('At least one measured run is required')
    if args.baseline:
        baseline_plot(series,args.figure)
        return
    runs=defaultdict(list)
    for row in series:
        runs[row['requested_events_s'],row['worker_count']].append(row)
    fig,panels=plt.subplots(3,2,figsize=(12,10),layout='constrained')
    throughput,lag,latency,cpu,memory,tasks=panels.flat
    colors=['tab:blue','tab:orange','tab:green','tab:red','tab:purple','tab:brown']
    for (rate,workers),rows in sorted(runs.items()):
        color=colors[(sorted({key[0] for key in runs}).index(rate)*2+workers-1)%len(colors)]
        label=f'{rate}/s · {workers} worker'
        speeds=[x['steady_checkpoint_rows_s'] for x in rows]
        line_width=.58 if workers==1 else .84
        pos=workers + (.06 if rate==max(x[0] for x in runs) else -.06)
        throughput.scatter([pos]*len(speeds),speeds,color=color,alpha=.7,label=label)
        throughput.hlines(median(speeds),pos-.04,pos+.04,color=color)
        for ri,row in enumerate(rows):
            steps=row['lag']
            lag.step([(x['t_ms']-steps[0]['t_ms'])/1000 for x in steps],[x['lag'] for x in steps],
                     where='post',color=color,alpha=line_width,label=label if not ri else None)
        times=sorted(t/1000 for row in rows for t in row['ack_latencies_ms'])
        latency.plot(times,[(i+1)/len(times) for i in range(len(times))],color=color,label=label)

    worker_stats=[]
    for row in series:
        pods=defaultdict(list)
        for snapshot in row['pod_metrics']:
            for pod in snapshot:
                if pod['metadata'].get('labels',{}).get('app')=='spark-worker':
                    pods[pod['metadata']['name']].extend(c['usage'] for c in pod['containers'])
        task_counts=sorted(row['executor_tasks'].values(),reverse=True)
        for i, value in enumerate(task_counts):
            tasks.scatter(row['key']+' / '+str(row['worker_count']),value,
                          marker=('o','x','s')[i%3],color=colors[(row['worker_count']-1)*2+i])
        for name,usage in sorted(pods.items()):
            worker_stats.append((row['key']+' / '+str(row['worker_count']),
                max(quantity(x['cpu'],'cpu')*1000 for x in usage),
                max(quantity(x['memory'])/1024**2 for x in usage)))
    for name, cpus, mem in worker_stats:
        cpu.scatter(name,cpus,color='tab:blue',alpha=.75)
        memory.scatter(name,mem,color='tab:orange',alpha=.75)
    throughput.set(title='Warmed throughput, ACK to final checkpoint',ylabel='Records/s',
                   xlabel='Spark workers',xticks=sorted({w for _,w in runs}),ylim=(0,None))
    lag.set(title='Kafka lag by run',xlabel='Seconds from start of run',ylabel='Offsets')
    latency.set(title='ACK → observed checkpoint latency',xlabel='Seconds',ylabel='Fraction of records')
    cpu.set(title='Peak sampled worker pod CPU',ylabel='mCPU')
    memory.set(title='Peak sampled worker pod memory',ylabel='MiB')
    tasks.set(title='Completed tasks on each executor',ylabel='Tasks')
    for panel in (throughput,lag,latency):
        panel.legend(fontsize=7)
    for panel in (cpu,memory,tasks):
        panel.tick_params(axis='x',labelrotation=40,labelsize=7)
        panel.set_xlabel('Target rate – repeat / worker count')
    fig.savefig(args.figure,dpi=145)


if __name__=='__main__':
    main()
