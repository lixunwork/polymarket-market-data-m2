"""Read-only time observations, distinct from proof of network latency."""
import re
import subprocess
import time


def observe_clock(*,runner=subprocess.run):
    start_utc,start_mono=time.time_ns(),time.monotonic_ns()
    result={'utc_start_ns':start_utc,'mono_start_ns':start_mono,'ntp_synchronized':None,
            'ntp_offset_ns':None,'ntp_uncertainty_estimate_ns':None,'source':'unavailable',
            'uncertainty_is_hard_bound':False}
    try:
        p=runner(['timedatectl','show','-p','NTPSynchronized','--value'],capture_output=True,text=True,timeout=2,check=False)
        if p.returncode==0 and p.stdout.strip() in ('yes','no'): result['ntp_synchronized']=p.stdout.strip()=='yes'
    except (OSError,subprocess.TimeoutExpired):pass
    try:
        p=runner(['chronyc','tracking'],capture_output=True,text=True,timeout=2,check=False)
        if p.returncode==0:
            text=p.stdout
            fields={k.strip():v.strip() for line in text.splitlines() if ':' in line for k,v in [line.split(':',1)]}
            system=re.fullmatch(r'([0-9.]+) seconds (fast|slow) of NTP time',fields.get('System time',''))
            delay=re.match(r'([0-9.]+) seconds',fields.get('Root delay',''));disp=re.match(r'([0-9.]+) seconds',fields.get('Root dispersion',''))
            if system and delay and disp and fields.get('Leap status')=='Normal':
                offset=float(system[1])*(1 if system[2]=='fast' else -1)
                result.update(source='chronyc tracking',ntp_offset_ns=round(offset*1e9),ntp_uncertainty_estimate_ns=round((abs(offset)+float(delay[1])/2+float(disp[1]))*1e9),ntp_synchronized=True)
    except (OSError,subprocess.TimeoutExpired,ValueError,OverflowError):pass
    if result['ntp_synchronized'] and result['ntp_offset_ns'] is None:
        sample = timesync_sample(runner)
        if sample:
            result.update(source='systemd-timesyncd last poll', last_poll=sample)
    result.update(utc_end_ns=time.time_ns(),mono_end_ns=time.monotonic_ns())
    return result


def timesync_sample(runner):
    """Last systemd-timesyncd poll, not a current correction or delay bound."""
    try:
        p = runner(["timedatectl", "timesync-status"], capture_output=True,
                   text=True, timeout=2, check=False)
        if p.returncode:
            return None
        fields = {k.strip(): v.strip() for line in p.stdout.splitlines()
                  if ":" in line for k, v in [line.split(":", 1)]}
        match = re.fullmatch(r"([+-]?[0-9.]+)(ns|us|µs|ms|s)", fields.get("Offset", ""))
        if match and fields.get("Leap") == "normal":
            scale = {"ns": 1, "us": 1000, "µs": 1000, "ms": 10**6, "s": 10**9}
            return dict(reported_offset_ns=round(float(match[1]) * scale[match[2]]),
                        poll_interval=fields.get("Poll interval"), delay=fields.get("Delay"),
                        jitter=fields.get("Jitter"), packet_count=fields.get("Packet count"))
    except (OSError, subprocess.TimeoutExpired, ValueError, OverflowError):
        pass
    return None
