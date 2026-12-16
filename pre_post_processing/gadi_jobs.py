#!/usr/bin/env python3
#=====================================================================
'''Track, stop and continue the PBS jobs that Create_History.py submits
with 'job = gadi' (NCI Gadi).

Used through Create_History.py, from the run directory:

    Create_History.py my.cfg --status       progress, job ids, time left
    Create_History.py my.cfg --stop         qdel every job, stop the monitor
    Create_History.py my.cfg --monitor      watch until done (see below)
    Create_History.py my.cfg --test-email   check that email can be sent

The monitor runs until every job has finished. Every 'status_email_hours'
(default 2) it emails the --status report to 'notify_email'. A job that
ends with ages left over (it ran out of walltime, or was killed) is
resubmitted to carry on, skipping completed ages, until the job is done.
A job that makes no progress between two attempts is not resubmitted
again. Run the monitor in an NCI persistent session, so that it keeps
running after you log out.

Files in the run directory:
    gadi_jobs.json              job ids, resubmissions, monitor heartbeat
    gadi_progress.part<N>.json  written by job <N> every minute
    gadi_stop                   created by --stop; removed on submission
'''
#=====================================================================
import datetime, json, math, os, shutil, socket, subprocess, sys, time

STATE_FILENAME = 'gadi_jobs.json'

# ages that failed (or were never completed), one per line with the
# reason; 'Create_History.py my.cfg --only-failed' reruns just these
FAILED_AGES_FILENAME = 'failed_ages.txt'
STOP_FILENAME = 'gadi_stop'

# a job longer than this is refused: Gadi's limit for a single node job
MAX_WALLTIME_SECONDS = 48 * 3600

#=====================================================================
def now():
    return datetime.datetime.now().strftime( '%H:%M:%S' )

def stamp( t ):
    return datetime.datetime.fromtimestamp( t ).strftime( '%Y-%m-%d %H:%M' )

def hms( seconds ):
    '''Duration as e.g. 1d 03:20 or 03:20 (hours:minutes).'''
    seconds = max( 0, int( seconds ) )
    days, rest = divmod( seconds, 86400 )
    text = '%02d:%02d' % (rest // 3600, (rest % 3600) // 60)
    return '%dd %s' % (days, text) if days else text

def parse_walltime( text ):
    '''hh:mm:ss (or mm:ss, or a number of seconds) -> seconds'''
    parts = [ int(p) for p in str(text).strip().split(':') ]
    seconds = 0
    for p in parts:
        seconds = seconds * 60 + p
    return seconds

#=====================================================================
def progress_path( cwd, part ):
    return os.path.join( cwd, 'gadi_progress.part%d.json' % part )

def write_json( path, data ):
    '''Write atomically, so a reader never sees half a file.'''
    tmp = '%s.tmp.%d' % (path, os.getpid())
    with open( tmp, 'w' ) as f:
        json.dump( data, f, indent=1 )
    os.replace( tmp, path )

def read_json( path ):
    try:
        with open( path ) as f:
            return json.load( f )
    except (IOError, OSError, ValueError):
        return None

def load_state( cwd ):
    return read_json( os.path.join( cwd, STATE_FILENAME ) )

def save_state( cwd, state ):
    write_json( os.path.join( cwd, STATE_FILENAME ), state )

#=====================================================================
def write_age_file( path, entries, header=() ):
    '''entries: (age, reason) pairs, written oldest first as
    '<age>  <reason>' lines after '#' comment lines.'''
    with open( path, 'w' ) as f:
        for line in header:
            f.write( '# %s\n' % line )
        f.write( '# age  reason\n' )
        for age, reason in sorted( entries, key=lambda e: -int(e[0]) ):
            reason = ' '.join( str(reason).split() )
            f.write( '%s  %s\n' % (age, reason[:300]) )

def read_age_file( path ):
    '''(age, reason) pairs from a file written by write_age_file, or any
    file with one age at the start of each line ('#' lines ignored).'''
    entries = []
    with open( path ) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith( '#' ):
                continue
            first, _, rest = line.replace( ',', ' ' ).partition( ' ' )
            entries.append( (int( first ), rest.strip()) )
    return entries

def failed_part_path( cwd, part ):
    stem, ext = os.path.splitext( FAILED_AGES_FILENAME )
    return os.path.join( cwd, '%s.part%d%s' % (stem, part, ext) )

def write_failed_summary( cwd, config_name='my.cfg' ):
    '''Merge the jobs' failed ages into failed_ages.txt, adding the ages a
    job never completed because it was given up, stopped, or its initial
    condition failed. Returns the number of ages listed.'''
    state = load_state( cwd )
    if not state:
        return 0
    stopped = os.path.exists( os.path.join( cwd, STOP_FILENAME ) )
    entries, still_running = {}, 0
    for part_key, info in state['parts'].items():
        part = int( part_key )
        progress = read_json( progress_path( cwd, part ) ) or {}
        # the job's own list when it finished normally, else what its
        # progress file recorded before it was killed
        path = failed_part_path( cwd, part )
        # written at the end of a job, just after its final progress update:
        # older than the progress file means a later job of this part ran
        if os.path.isfile( path ) and \
                os.path.getmtime( path ) >= progress.get( 'updated', 0 ) - 5:
            for age, reason in read_age_file( path ):
                entries[age] = reason
        else:
            for age, reason in progress.get( 'failed_reasons', {} ).items():
                entries[int(age)] = reason
        outcome = info.get('outcome') or ''
        if job_state( info.get('job_id') or 'none' ):
            still_running += 1
            continue
        if outcome.startswith( 'gave up' ) or outcome.startswith( 'stopped' ) \
                or progress.get('ic_failed') or stopped:
            finished = set( progress.get('ok', []) ) | set( progress.get('skipped', []) )
            why = outcome or ('stopped with --stop' if stopped else 'job did not finish')
            for age in progress.get('ages', []):
                if age not in finished and age not in entries:
                    entries[age] = 'not completed: %s' % why
    header = [ 'ages that failed or were not completed, written %s' % stamp( time.time() ),
               'rerun only these with: Create_History.py %s --only-failed' % config_name ]
    if still_running:
        header.append( 'INCOMPLETE LIST: %d job(s) still queued or running' % still_running )
    path = os.path.join( cwd, FAILED_AGES_FILENAME )
    if entries or os.path.exists( path ):
        write_age_file( path, entries.items(), header )
    return len( entries )

#=====================================================================
def job_state( job_id ):
    '''PBS state letter (Q queued, R running, H held, E exiting, ...) or
    None once the job has finished. qstat fails for finished jobs.'''
    try:
        p = subprocess.run( ['qstat', '-f', job_id], stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, universal_newlines=True )
    except OSError:
        return None
    if p.returncode != 0:
        return None
    for line in p.stdout.splitlines():
        key, _, value = line.partition( '=' )
        if key.strip() == 'job_state':
            state = value.strip()
            # F (finished) only appears with qstat -x, but be safe
            return None if state == 'F' else state
    return None

def active_jobs( cwd ):
    '''(part, job_id) of every job of the last submission still queued
    or running.'''
    state = load_state( cwd )
    if not state:
        return []
    active = []
    for part, info in sorted( state['parts'].items(), key=lambda kv: int(kv[0]) ):
        if info.get('job_id') and job_state( info['job_id'] ):
            active.append( (int(part), info['job_id']) )
    return active

def qsub( cwd, script, resume=False ):
    '''Submit; return the job id, or None. resume=True makes the job skip
    ages that already completed (see the job script).'''
    cmd = [ 'qsub' ]
    if resume:
        cmd += [ '-v', 'CH_RESUME=1' ]
    cmd.append( script )
    p = subprocess.run( cmd, cwd=cwd, stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE, universal_newlines=True )
    if p.returncode != 0:
        print( now(), 'qsub %s failed: %s' % (script, p.stderr.strip()) )
        return None
    return p.stdout.strip()

#=====================================================================
def record_submission( cwd, control_d, config_path, job_ids ):
    '''Start a new gadi_jobs.json for a fresh submission.'''
    state = { 'config': config_path,
              'submitted': time.time(),
              'njobs': len( job_ids ),
              'nproc': int( control_d.get('nproc', 48) ),
              'walltime': str( control_d.get('walltime', '10:00:00') ),
              'last_email': time.time(),
              'parts': {} }
    for part, job_id in enumerate( job_ids ):
        state['parts'][str(part)] = { 'job_id': job_id, 'history': [job_id],
                                       'resubmits': 0, 'done_at_submit': 0,
                                       'outcome': None }
    save_state( cwd, state )
    stop_file = os.path.join( cwd, STOP_FILENAME )
    if os.path.exists( stop_file ):
        os.remove( stop_file )

#=====================================================================
def check_walltime_plan( control_d, n_ages, njobs, ncpus ):
    '''Problems (fatal) and notes about whether the walltime is enough.
    Without 'est_hours_per_age' only the 48 hour limit can be checked.'''
    problems, notes = [], []
    try:
        walltime = parse_walltime( control_d.get('walltime', '10:00:00') )
    except ValueError:
        return [ "'walltime' must look like hh:mm:ss" ], notes
    if walltime > MAX_WALLTIME_SECONDS:
        problems.append( "'walltime' is more than Gadi's 48:00:00 limit for a "
                         "single node job. Use 48:00:00 or less: the monitor "
                         "resubmits jobs that run out of time" )
    margin = 60 * float( control_d.get('walltime_margin_minutes', 15) )
    if walltime <= margin:
        problems.append( "'walltime' must be longer than walltime_margin_minutes "
                         "(default 15)" )

    est = control_d.get('est_hours_per_age')
    if est and not problems:
        est = float( est ) * 3600
        per_job = math.ceil( n_ages / njobs )
        need = math.ceil( per_job / ncpus ) * est
        usable = walltime - margin
        if est > usable:
            problems.append( "an age is expected to take %s but each job has "
                             "only %s (walltime less the margin): no age could "
                             "finish. Raise walltime" % (hms(est), hms(usable)) )
        else:
            # whole ages per job: a job does not start an age it cannot finish
            waves_per_job = max( 1, int( usable // est ) )
            jobs_in_turn = math.ceil( math.ceil( per_job / ncpus ) / waves_per_job )
            notes.append( 'estimate: each job has about %d age(s), needing about %s '
                          'of the %s walltime' % (per_job, hms(need), hms(walltime)) )
            if jobs_in_turn > 1:
                fit = math.ceil( n_ages / (ncpus * waves_per_job) )
                notes.append( 'that is more than one walltime: each job will be '
                              'resubmitted up to %d time(s) by the monitor, which '
                              'must be running. With njobs = %d it would fit in one '
                              'walltime' % (jobs_in_turn - 1, fit) )
    return problems, notes

#=====================================================================
def part_summary( progress ):
    '''Counts for one job from its progress file.'''
    total = len( progress.get('ages', []) )
    ok = len( progress.get('ok', []) )
    skipped = len( progress.get('skipped', []) )
    failed = len( progress.get('failed', []) )
    deferred = len( progress.get('deferred', []) )
    return total, ok, skipped, failed, deferred

def status_report( cwd ):
    '''The text shown by --status and sent by email.'''
    state = load_state( cwd )
    if not state:
        return 'no gadi submission found in %s (no %s)' % (cwd, STATE_FILENAME)

    nproc = state.get('nproc', 48)
    lines = []
    lines.append( 'Create_History gadi run in %s' % cwd )
    lines.append( 'report at %s, submitted %s' % (stamp(time.time()), stamp(state['submitted'])) )
    if os.path.exists( os.path.join( cwd, STOP_FILENAME ) ):
        lines.append( 'STOPPED with --stop' )
    lines.append( '' )

    durations = []
    rows = []
    totals = [0, 0, 0, 0]  # ages, done, failed, running
    etas = []
    warnings = []
    for part_key, info in sorted( state['parts'].items(), key=lambda kv: int(kv[0]) ):
        part = int( part_key )
        pbs_state = job_state( info['job_id'] ) if info.get('job_id') else None
        progress = read_json( progress_path( cwd, part ) ) or {}
        total, ok, skipped, failed, deferred = part_summary( progress )
        running = progress.get('in_flight', []) if pbs_state == 'R' else []
        durations += [ d for _, d in progress.get('durations', []) ]
        done = ok + skipped

        if pbs_state == 'R' and progress.get('deadline'):
            left = 'wall left %s' % hms( progress['deadline'] - time.time() )
        elif pbs_state:
            left = { 'Q': 'queued', 'H': 'held', 'E': 'exiting' }.get( pbs_state, pbs_state )
        else:
            left = info.get('outcome') or \
                   ('stopped' if os.path.exists( os.path.join( cwd, STOP_FILENAME ) ) else
                    'ended' if progress else 'no progress yet')
        rows.append( '%4d  %-14s %-2s %4d/%-4d %6d %7d  %s' % (
            part, info.get('job_id', '-')[:14], pbs_state or '-', done, total,
            failed, len(running), left ) )

        totals[0] += total; totals[1] += done; totals[2] += failed
        totals[3] += len( running )
        if progress.get('ic_failed'):
            warnings.append( 'job %d: the INITIAL CONDITION FAILED - see '
                             'critical_errors.part%d.log' % (part, part) )
        if info.get('outcome') and info['outcome'].startswith('gave up'):
            warnings.append( 'job %d: %s' % (part, info['outcome']) )

        remaining = total - done - failed if progress else None
        etas.append( (part, remaining, pbs_state) )

    lines.append( 'part  job id         st  done/total failed running  time' )
    lines += rows
    lines.append( '' )
    lines.append( 'total: %d of %d ages done, %d failed, %d running' %
                  (totals[1], totals[0], totals[2], totals[3]) )

    if durations:
        mean = sum( durations ) / len( durations )
        lines.append( 'time per age: mean %s, max %s (%d ages measured)' %
                      (hms(mean), hms(max(durations)), len(durations)) )
        longest = 0
        for part, remaining, pbs_state in etas:
            if remaining is None:
                continue
            longest = max( longest, math.ceil( remaining / nproc ) * mean )
        if totals[1] + totals[2] < totals[0]:
            lines.append( 'estimated time left: %s (computing time, not counting '
                          'time waiting in the queue)' % hms( longest ) )
        walltime = parse_walltime( state.get('walltime', '0') )
        if walltime and max( durations ) > 0.8 * walltime:
            warnings.append( 'the slowest age took %s, close to the %s walltime: '
                             'raise walltime' % (hms(max(durations)), hms(walltime)) )
    else:
        lines.append( 'time left: not known until the first ages finish' )

    n_failed = write_failed_summary( cwd, os.path.basename( state.get('config', 'my.cfg') ) )
    if n_failed:
        lines.append( 'failed or not completed: %d age(s), listed in %s; rerun them '
                      'with --only-failed' % (n_failed, FAILED_AGES_FILENAME) )

    monitor = state.get('monitor')
    if monitor:
        age = time.time() - monitor.get('heartbeat', 0)
        alive = 'running' if age < 3 * 60 * monitor.get('poll_minutes', 5) else \
                'NOT RUNNING (last seen %s ago)' % hms( age )
        lines.append( 'monitor: %s on %s (pid %s)' % (alive, monitor.get('host'), monitor.get('pid')) )
    else:
        lines.append( 'monitor: never started - jobs that run out of walltime will '
                      'not be resubmitted' )

    if warnings:
        lines.append( '' )
        lines += [ 'WARNING: ' + w for w in warnings ]

    running = []
    for part_key in sorted( state['parts'], key=int ):
        progress = read_json( progress_path( cwd, int(part_key) ) ) or {}
        if job_state( state['parts'][part_key].get('job_id', '') or 'none' ) != 'R':
            continue
        for item in progress.get('in_flight', []):
            running.append( '  job %s on %s: %4s Ma pid %-7s %s  %s' % (
                part_key, progress.get('host', '?').split('.')[0], item['age'],
                item.get('pid', '?'), hms( time.time() - item['started'] ),
                item.get('progress', '')[:40] ) )
    if running:
        lines.append( '' )
        lines.append( 'ages running now (hh:mm elapsed):' )
        lines += running

    return '\n'.join( lines )

#=====================================================================
def stop_all( cwd ):
    '''qdel every job of the submission and tell the monitor to stop.'''
    with open( os.path.join( cwd, STOP_FILENAME ), 'w' ) as f:
        f.write( 'stopped %s\n' % stamp( time.time() ) )
    active = active_jobs( cwd )
    for part, job_id in active:
        p = subprocess.run( ['qdel', job_id], stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, universal_newlines=True )
        print( now(), 'qdel %s (job %d): %s' % (job_id, part,
               'ok' if p.returncode == 0 else p.stderr.strip()) )
    if not active:
        print( now(), 'no jobs were queued or running' )
    print( now(), 'the monitor, if running, stops at its next check' )
    state = load_state( cwd ) or {}
    write_failed_summary( cwd, os.path.basename( state.get('config', 'my.cfg') ) )
    print( now(), 'ages that were running may have partial outputs; they are '
                  'redone when you submit again' )

#=====================================================================
def send_email( address, subject, body ):
    '''Send with the system mail command. Returns True on success.'''
    if not address:
        return False
    if not body.endswith( '\n' ):
        body += '\n'
    for program in ('mail', 'mailx'):
        path = shutil.which( program )
        if path:
            p = subprocess.run( [path, '-s', subject, address], input=body,
                                universal_newlines=True, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE )
            if p.returncode == 0:
                return True
            print( now(), 'email with %s failed: %s' % (program, p.stderr.strip()) )
    sendmail = shutil.which( 'sendmail' ) or '/usr/sbin/sendmail'
    if os.path.exists( sendmail ):
        message = 'To: %s\nSubject: %s\n\n%s\n' % (address, subject, body)
        p = subprocess.run( [sendmail, '-t'], input=message, universal_newlines=True,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE )
        if p.returncode == 0:
            return True
        print( now(), 'email with sendmail failed: %s' % p.stderr.strip() )
    print( now(), 'could not send email to %s (no working mail, mailx or sendmail)' % address )
    return False

#=====================================================================
def monitor( cwd, control_d ):
    '''Watch the jobs until all are finished: resubmit jobs that ended with
    ages left over, and email a status report every status_email_hours.'''

    state = load_state( cwd )
    if not state:
        print( now(), 'CRITICAL: no gadi submission found here (no %s)' % STATE_FILENAME )
        sys.exit(1)

    email = control_d.get('notify_email')
    email_every = 3600 * float( control_d.get('status_email_hours', 2) )
    poll_minutes = float( control_d.get('monitor_poll_minutes', 5) )
    max_resubmits = int( control_d.get('max_resubmits', 20) )
    name = os.path.basename( cwd )

    if not email:
        print( now(), "note: 'notify_email' is not set - no status emails" )
    print( now(), 'monitoring %s: checking every %g min, emailing every %g h' %
           (cwd, poll_minutes, email_every / 3600) )

    while True:
        state = load_state( cwd )
        state['monitor'] = { 'host': socket.gethostname(), 'pid': os.getpid(),
                             'heartbeat': time.time(), 'poll_minutes': poll_minutes }
        save_state( cwd, state )

        if os.path.exists( os.path.join( cwd, STOP_FILENAME ) ):
            print( now(), 'stopped with --stop; monitor exiting' )
            send_email( email, 'Create_History %s: stopped' % name, status_report( cwd ) )
            return

        events = []
        unfinished = 0
        for part_key, info in sorted( state['parts'].items(), key=lambda kv: int(kv[0]) ):
            if info.get('outcome'):
                continue
            part = int( part_key )
            if job_state( info['job_id'] ):
                unfinished += 1
                continue

            # the job has ended: decide whether it needs to carry on
            progress = read_json( progress_path( cwd, part ) ) or {}
            total, ok, skipped, failed, deferred = part_summary( progress )
            done = ok + skipped
            # 'finished' is set when the job's run ended normally; without
            # it the job was killed (walltime, memory) or never started
            if progress.get('ic_failed'):
                info['outcome'] = 'stopped: initial condition failed'
                events.append( 'job %d: initial condition FAILED' % part )
            elif progress.get('finished') and progress.get('job_id') == info['job_id'] \
                    and not deferred:
                info['outcome'] = 'complete' if not failed else 'complete, %d failed' % failed
                events.append( 'job %d: %s' % (part, info['outcome']) )
            elif info['resubmits'] >= max_resubmits:
                info['outcome'] = 'gave up after %d resubmissions' % max_resubmits
                events.append( 'job %d: %s' % (part, info['outcome']) )
            elif info['resubmits'] > 0 and done <= info.get('done_at_submit', 0):
                info['outcome'] = 'gave up: no age completed in the last job ' \
                                  '(check its output and memory use)'
                events.append( 'job %d: %s' % (part, info['outcome']) )
            else:
                job_id = qsub( cwd, 'gadi_part%d.pbs' % part, resume=True )
                if job_id:
                    reason = 'out of walltime' if progress.get('finished') else \
                             'killed (walltime or memory) or failed to start'
                    info['resubmits'] += 1
                    info['done_at_submit'] = done
                    info['job_id'] = job_id
                    info['history'].append( job_id )
                    unfinished += 1
                    events.append( 'job %d: %s with %d of %d ages done, resubmitted as %s' %
                                   (part, reason, done, total, job_id) )
                else:
                    info['outcome'] = 'gave up: qsub failed'
                    events.append( 'job %d: resubmission FAILED' % part )
            save_state( cwd, state )

        for event in events:
            print( now(), event )

        if unfinished == 0:
            print( now(), 'all jobs have finished; monitor exiting' )
            write_failed_summary( cwd, os.path.basename( state.get('config', 'my.cfg') ) )
            print( status_report( cwd ) )
            state = load_state( cwd )
            clean = all( info.get('outcome') == 'complete' for info in state['parts'].values() ) \
                    and not os.path.exists( os.path.join( cwd, FAILED_AGES_FILENAME ) )
            send_email( email, 'Create_History %s: finished%s' %
                        (name, '' if clean else ' WITH PROBLEMS'), status_report( cwd ) )
            return

        problems = [ e for e in events if 'FAILED' in e or 'gave up' in e ]
        due = time.time() - state.get('last_email', 0) >= email_every
        if problems or due:
            subject = 'Create_History %s: %s' % (name, 'PROBLEM' if problems else 'status')
            body = status_report( cwd )
            if events:
                body = 'Since the last check:\n  ' + '\n  '.join( events ) + '\n\n' + body
            if send_email( email, subject, body ) or due:
                state = load_state( cwd )
                state['last_email'] = time.time()
                save_state( cwd, state )

        time.sleep( 60 * poll_minutes )

#=====================================================================
def command( cwd, control_d, argv ):
    '''Handle --status, --stop, --monitor, --test-email. Returns True if
    one of them was given.'''
    if '--status' in argv:
        print( status_report( cwd ) )
    elif '--stop' in argv:
        stop_all( cwd )
    elif '--monitor' in argv:
        monitor( cwd, control_d )
    elif '--test-email' in argv:
        address = control_d.get('notify_email')
        if not address:
            print( now(), "set 'notify_email' in the configuration file first" )
            sys.exit(1)
        ok = send_email( address, 'Create_History test email from %s' % socket.gethostname(),
                         status_report( cwd ) )
        print( now(), 'sent - check your inbox' if ok else 'FAILED' )
        sys.exit( 0 if ok else 1 )
    else:
        return False
    return True
