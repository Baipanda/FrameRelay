import os, socket, struct, subprocess as sp, sys, uuid, time
from pathlib import Path

build = Path(sys.argv[1])
name = "fr-" + uuid.uuid4().hex
cmd = [build / "frame", name]
broker = sp.Popen([build / "broker", name])
children = []

def call(*args, data=b""):
    return sp.check_output(cmd + list(args), input=data, timeout=5)

def sub(topic, n, mode, delay="0"):
    child = sp.Popen(cmd+["sub",topic,str(n),mode,delay],stdout=sp.PIPE,stderr=sp.PIPE)
    children.append(child)
    assert child.stderr.readline()==b"ready\n"
    return child

def frame(t):
    return struct.pack("<QI",t,4096)+bytes([t])*4096

try:
    for _ in range(200):
        if sp.run(cmd+["stats"],capture_output=True).returncode==0:
            break
        time.sleep(.01)
    slow = sub("cam",2,"latest","250")
    other = sub("imu",1,"drop")
    first = sub("cam",1,"drop")
    call("pub","cam",data=frame(1))
    assert slow.stdout.read(4108)==frame(1)
    assert first.communicate(timeout=4)[0]==frame(1)
    call("pub","cam",data=frame(2)+frame(3))
    call("pub","imu",data=frame(4))
    assert other.communicate(timeout=4)[0]==frame(4)
    assert slow.communicate(timeout=4)[0]==frame(3)
    assert call("stats")==b"published=4 delivered=4 dropped=1\n"
    dead = sub("cam",0,"drop","5000")
    call("pub","cam",data=frame(5))
    assert dead.stdout.read(4108)==frame(5)
    dead.kill(); dead.wait()
    with socket.socket(socket.AF_UNIX,socket.SOCK_SEQPACKET) as bad:
        bad.connect("\0"+name)
        bad.send(b"invalid")
        assert bad.recv(1)==b""
    again=sub("cam",1,"latest")
    call("pub","cam",data=frame(6))
    assert again.communicate(timeout=5)[0]==frame(6)
    recorder=sub("archive",0,"record","5000")
    pub=sp.Popen(cmd+["pub","archive"],stdin=sp.PIPE,stderr=sp.PIPE)
    children.append(pub)
    pub.stdin.write(frame(7)); pub.stdin.close()
    assert recorder.stdout.read(4108)==frame(7)
    assert pub.poll() is None
    assert sp.run(cmd+["pub","archive"],input=frame(8),capture_output=True,timeout=3).returncode!=0
    recorder.kill();recorder.wait()
    assert pub.wait(timeout=3)!=0
finally:
    for p in children+[broker]:
        if p.poll() is None:
            p.kill()
        p.wait()
