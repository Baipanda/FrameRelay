"""Run with python3 roundtrip.py build ../ChronoLog/build/archive."""
from pathlib import Path
import struct
import subprocess as sp
import sys
import tempfile
import time
import uuid

build, archive = map(Path,sys.argv[1:])
name="roundtrip-"+uuid.uuid4().hex
frame=[build/"frame",name]
procs=[]
def spawn(args,**kw):
    child=sp.Popen(args,**kw)
    procs.append(child)
    return child

def subscribe(topic,count,policy,delay=0):
    child=spawn(frame+["sub",topic,str(count),policy,str(delay)],stdout=sp.PIPE,stderr=sp.PIPE)
    assert child.stderr.readline()==b"ready\n"
    return child

def sample(i):
    return struct.pack("<QI",i*10000,65536)+bytes([i])*65536

with tempfile.TemporaryDirectory() as directory:
    try:
        broker=spawn([build/"broker",name])
        for _ in range(200):
            if sp.run(frame+["stats"],capture_output=True).returncode==0:
                break
            time.sleep(.01)
        recorder=subscribe("camera",120,"record")
        preview=subscribe("camera",0,"latest",50)
        writer=spawn([archive,"record",directory,"1048576","8"],stdin=recorder.stdout)
        recorder.stdout.close()
        sp.run(frame+["pub","camera"],input=b"".join(map(sample,range(120))),timeout=12,check=True)
        assert recorder.wait(timeout=4)==writer.wait(timeout=4)==0
        sp.run([archive,"inspect",directory],check=True)
        sp.run(frame+["stats"],check=True)
        # Replay through a second topic. Verify complete bytes at the last subscriber.
        reader=subscribe("playback",40,"record")
        replay=spawn([archive,"replay",directory,"300000","690000"],stdout=sp.PIPE)
        sender=spawn(frame+["pub","playback"],stdin=replay.stdout)
        replay.stdout.close()
        got=reader.communicate(timeout=8)[0]
        assert sender.wait(timeout=4)==reader.returncode==replay.wait(timeout=4)==0
        assert got==b"".join(map(sample,range(30,70)))
        print("PASS: 120 recorded, 40 replayed, all timestamps and payloads match")
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.kill()
            proc.wait()
