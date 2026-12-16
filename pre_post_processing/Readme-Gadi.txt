Running Create_History.py on Gadi (NCI)
=======================================

Replace these throughout:
    ab12   your NCI project code
    USER   your NCI username

STATUS: the 'gadi' mode has been tested only with a fake PBS (qsub,
qstat, qdel) and dummy inputs on macOS. It has not yet run on Gadi or with real data. Do the
small test in step 6 before a production run.


1. HOW IT WORKS
---------------
You run Create_History.py once, on a login node. It checks the inputs,
splits the ages between 'njobs' PBS jobs (every n-th age each), writes
gadi_part<N>.pbs files and submits them with qsub. Each job uses one node.

    njobs = 8, nproc = 48  ->  384 cores

Do not ask for more than one node in a single job: the script cannot
use it.

A job never runs longer than its walltime (at most 48 hours on Gadi). It
does not start an age that it expects to still be running when the
walltime ends; those ages are 'deferred'. The monitor (step 7) resubmits
a job that ended with ages left over, and the new job skips the ages that
already completed, so a run can last longer than 48 hours in total.


2. SET UP (once)
----------------
Log in and go to your project space:

    ssh USER@gadi.nci.org.au
    mkdir -p /g/data/ab12/USER && cd /g/data/ab12/USER

Get the code:

    git clone https://github.com/sabinz/citcoms.git

Install Miniforge and the dependencies (login node: compute nodes have no
internet access):

    wget https://github.com/conda-forge/miniforge/releases/latest/download/Miniforge3-Linux-x86_64.sh
    bash Miniforge3-Linux-x86_64.sh -b -p /g/data/ab12/USER/miniforge3
    source /g/data/ab12/USER/miniforge3/etc/profile.d/conda.sh
    conda create -n citcoms -c conda-forge python=3.12 numpy scipy gmt=6.5

Create /g/data/ab12/USER/env.sh containing these two lines:

    source /g/data/ab12/USER/miniforge3/etc/profile.d/conda.sh
    conda activate citcoms

Then, at the start of every login session:

    source /g/data/ab12/USER/env.sh
    export PATH=/g/data/ab12/USER/citcoms/pre_post_processing:$PATH


3. COPY THE INPUT DATA
----------------------
Needed:
  - your .cfg file
  - the CitcomS pid file and coordinate files
  - age grids
  - GPlates exports (subduction lines, velocities)
  - no-assimilation stencils, and any other file your settings use

Option A: rsync (simplest), run on your own computer:

    rsync -avP inputs/ USER@gadi-dm.nci.org.au:/g/data/ab12/USER/inputs/

Option B: Globus (better for large transfers; it only moves files).
  - /g/data: ask the NCI helpdesk for a Globus endpoint for your project.
  - Or run Globus Connect Personal (gcp) on Gadi:
        ./globusconnectpersonal -setup
        ./globusconnectpersonal -start -restrict-paths rw/g/data/ab12,rw/scratch/ab12
    It must stay running during the transfer. Use the login node only for
    small, occasional transfers; otherwise run it in a copyq job (10 hour
    limit) and qdel the job when the transfer finishes.
  - Your own computer also needs Globus Connect Personal.
  - Your project's lead chief investigator must review the Privacy
    Collection Notice before you use Globus.


4. CONFIGURE
------------
In a run directory on /g/data or /scratch:

    Create_History.py -d

This writes geodynamic_framework_defaults.conf. Edit it so every path
points to its Gadi location.

In your .cfg, change or add the lines below. Edit existing lines rather
than adding a second copy of a setting.

    job = gadi
    njobs = 8
    nproc = 48                  ; cores per job (max 48 normal, 104 normalsr)
    project = ab12
    storage = gdata/ab12+scratch/ab12
    queue = normal
    mem = 190                   ; GB per job, a number only
    walltime = 10:00:00         ; per job, maximum 48:00:00
    jobname = mkhist
    notify_email = you@example.org  ; PBS mail per job, and monitor status emails
    status_email_hours = 2      ; how often the monitor emails a status report
    est_hours_per_age = 1.5     ; optional: your best guess, to check walltime
    env_setup = /g/data/ab12/USER/env.sh
    OVERWRITE_EXISTING = False  ; a resubmission skips finished ages

Optional, with their defaults:
    walltime_margin_minutes = 15  ; no age is started this close to the walltime
    max_resubmits = 20            ; per job, by the monitor
    monitor_poll_minutes = 5      ; how often the monitor checks the jobs

Check:
  - A .cfg copied from an old run or from 'Create_History.py -e' may have
    'mem = 8' and 'walltime = 3:00:00'. Change both.
  - Use absolute paths everywhere.
  - To work only in scratch, use storage = scratch/ab12 and put the code,
    env.sh, inputs and outputs under /scratch/ab12 instead of /g/data.
    Scratch is not for long-term storage: copy results off it.
  - 'storage' must list every project whose /g/data or /scratch holds the
    code, the environment, any input or any output. Submission checks the
    paths in your .cfg and geodynamic_framework_defaults.conf and refuses
    if one is missing, naming the entry to add.
  - Ages come from age_start/age_end, or from age_list (oldest first).
    Keep age_start/age_end set even when using age_list.


5. SUBMIT
---------
From the run directory, on a login node:

    Create_History.py my_run.cfg

If input files are missing you are asked whether to proceed. Answer 'n'
unless you expect those ages to fail; the full list is in
missing_inputs_report.txt.

Submission refuses a walltime over 48:00:00. With est_hours_per_age set,
it also says how long each job needs and whether that fits in one
walltime; if not, the monitor resubmits each job (start the monitor!).
Refine est_hours_per_age from the 'time per age' that --status reports.

Then start the monitor (step 7).


6. TEST FIRST
-------------
Before a full run, use a few ages in a separate run directory with
separate output directories:

    njobs = 2
    age_list = 3,2,1,0      (use ages you have data for)
    walltime = 01:00:00

Check that:
  - both jobs finish and critical_errors.part*.log do not exist
  - outputs for all four ages exist and look right (compare one age with
    a run on your own machine)
  - 'Memory Used' at the end of mkhist_*.o<jobid> is well below the request
  - Create_History.py my_run.cfg --test-email reaches your inbox. Run it
    in the persistent session (step 7), as that is where the monitor runs.
    If it fails, the run still works; you just get no status emails.


7. TRACK, STOP AND CONTINUE
---------------------------
All from the run directory, with env.sh sourced:

    Create_History.py my_run.cfg --status
        Each job: PBS job id, state (Q queued, R running), ages done,
        failures, walltime left. Then the time per age, an estimate of the
        computing time left (not counting time waiting in the queue), and
        every age running now with its process id and latest step.

    Create_History.py my_run.cfg --stop
        qdel every job and stop the monitor. Ages that were running are
        redone when you submit again.

    Create_History.py my_run.cfg --monitor
        Runs until every job has finished. Every 5 minutes it checks the
        jobs; a job that ended with ages left over is resubmitted. Every
        status_email_hours it emails the --status report, and it emails at
        once when something goes wrong and when the run is finished. It
        gives up on a job that completed no age since its last
        resubmission (e.g. an age longer than the walltime, or out of
        memory), and after max_resubmits.

The monitor must keep running for days, so run it in an NCI persistent
session, which survives logging out (not on a login node, where long
processes are stopped):

    persistent-sessions start -p ab12 mkhist
    ssh <the address that command prints>
    source /g/data/ab12/USER/env.sh
    export PATH=/g/data/ab12/USER/citcoms/pre_post_processing:$PATH
    cd <run directory>
    nohup Create_History.py my_run.cfg --monitor > monitor.log 2>&1 &
    exit

--status shows whether the monitor is alive. If it is not (e.g. after
NCI's quarterly maintenance, which ends persistent sessions), start it
again the same way: it picks up where it was. When done:

    persistent-sessions list
    persistent-sessions kill <uuid>

    Create_History.py my_run.cfg --only-failed
        Rerun only the ages listed in failed_ages.txt (see step 8).

Other commands:
    qstat -u $USER              your jobs
    qcat <jobid>                output so far of a running job
    lquota                      disk space
    nci_account -P ab12         remaining service units

Files in the run directory:
    failed_ages.txt                  ages that failed or were not completed
    gadi_jobs.json                   job ids, resubmissions, monitor state
    gadi_progress.part<N>.json       progress of job N, updated every minute
    gadi_part<N>.pbs                 job script N
    mkhist_<N>.o<jobid>              job output, written when the job ends
    critical_errors.part<N>.log      real failures
    warnings_summary.part<N>.log     GMT warnings (informational)
    missing_inputs_report.part<N>.txt
    <age>/make_history.log           full log for one age


8. IF SOMETHING FAILS
---------------------
Failed ages are listed in failed_ages.txt, one per line with the reason
(the full reason is in critical_errors.part<N>.log). It also lists ages
that were never completed: those of a job the monitor gave up on or that
you stopped, and those not run because the initial condition failed.
The monitor writes it when the run ends; --status and --stop update it.
In an smp run, Create_History.py writes it at the end of the run.

Fix the cause, then rerun only those ages:

    Create_History.py my_run.cfg --only-failed

This submits jobs (gadi) or runs (smp) just those ages, rebuilding them
even if OVERWRITE_EXISTING = False. The list it used is kept as
rerun_ages-<date>.txt, and failed_ages.txt is renamed with -old-<date>,
so afterwards failed_ages.txt shows only what failed in the rerun. Start
the monitor again for a gadi rerun. The initial condition is built only
if the oldest age of the whole run is in the list.

To rerun ages of your own choosing, put them one per line in a file and
use --ages-file <file> instead of --only-failed.

Initial condition (only job 0 builds it). If it fails, job 0 stops but
the OTHER JOBS KEEP RUNNING. The monitor emails you at once; run --stop
if the other ages are no use without it.

A job was killed (walltime or memory). The monitor resubmits it. Ages
that were running when it was killed are redone: an age only counts as
finished if its <age>/make_history.log contains 'make_history_for_age.py
completed successfully', so incomplete output files are not kept.
If the monitor gives up on a job:
  - Out of memory ('Memory Used' near the request in mkhist_<N>.o<jobid>):
    lower nproc (keep mem).
  - An age takes longer than the walltime: raise walltime (max 48:00:00).
Then submit again (step 5): finished ages are skipped if
OVERWRITE_EXISTING = False.

Automatic rerun. The jobs use '#PBS -r y', so PBS may restart one after a
system fault. Ages are redone as above.

Resubmitting. Run the same command again once all previous jobs have
finished. While any are still queued or running, submission refuses;
use --stop first if you mean to restart.


9. COST
-------
normal and normalsr charge 2 SU per resource-hour, for the time used.
A full normal node (48 cores) for 10 hours is about 960 SU, so eight such
jobs are about 7,700 SU. Requesting most of a node's memory is charged
like requesting most of its cores, even if nproc is small.


REFERENCES
----------
https://opus.nci.org.au/spaces/Help/pages/90308823/Queue+Limits
https://opus.nci.org.au/spaces/Help/pages/236880317/File+Transfer...
https://sydney-informatics-hub.github.io/usyd-gadi-onboarding-guide/notebooks/05_data_transfer.html
