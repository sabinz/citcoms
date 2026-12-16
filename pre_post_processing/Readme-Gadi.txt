Running Create_History.py on Gadi (NCI)
=======================================

Replace these throughout:
    ab12   your NCI project code
    USER   your NCI username

STATUS: the 'gadi' mode has been tested only with a fake qsub and dummy
inputs on macOS. It has not yet run on Gadi or with real data. Do the
small test in step 6 before a production run.


1. HOW IT WORKS
---------------
You run Create_History.py once, on a login node. It checks the inputs,
splits the ages between 'njobs' PBS jobs (every n-th age each), writes
gadi_part<N>.pbs files and submits them with qsub. Each job uses one node.

    njobs = 8, nproc = 48  ->  384 cores

Do not ask for more than one node in a single job: the script cannot
use it.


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
    walltime = 10:00:00         ; maximum 48:00:00
    jobname = mkhist
    notify_email = you@example.org  ; optional; one email per job start and end
    env_setup = /g/data/ab12/USER/env.sh
    OVERWRITE_EXISTING = False  ; a resubmission skips finished ages

Check:
  - A .cfg copied from an old run or from 'Create_History.py -e' may have
    'mem = 8' and 'walltime = 3:00:00'. Change both.
  - Use absolute paths everywhere.
  - To work only in scratch, use storage = scratch/ab12 and put the code,
    env.sh, inputs and outputs under /scratch/ab12 instead of /g/data.
    Scratch is not for long-term storage: copy results off it.
  - 'storage' must list every project whose /g/data or /scratch holds the
    code, the environment, any input or any output.
  - Ages come from age_start/age_end, or from age_list (oldest first).
    Keep age_start/age_end set even when using age_list.


5. SUBMIT
---------
From the run directory, on a login node:

    Create_History.py my_run.cfg

If input files are missing you are asked whether to proceed. Answer 'n'
unless you expect those ages to fail; the full list is in
missing_inputs_report.txt.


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


7. MONITOR
----------
    qstat -u $USER              job states
    qcat <jobid>                output of a running job
    qdel <jobid>                cancel a job
    lquota                      disk space
    nci_account -P ab12         remaining service units

Files in the run directory:
    mkhist_<N>.o<jobid>              job output, written when the job ends
    critical_errors.part<N>.log      real failures
    warnings_summary.part<N>.log     GMT warnings (informational)
    missing_inputs_report.part<N>.txt
    <age>/make_history.log           full log for one age


8. IF SOMETHING FAILS
---------------------
Initial condition (only job 0 builds it). If it fails, job 0 stops but
the OTHER JOBS KEEP RUNNING. Check critical_errors.part0.log early and
qdel the others if necessary.

Job hit walltime or ran out of memory. Output files of ages that were
running at that moment may be incomplete. With OVERWRITE_EXISTING = False
any non-empty output counts as finished, so delete the outputs of those
ages first. They are the ages whose <age>/make_history.log does not
contain 'make_history_for_age.py completed successfully'.
  - Out of memory: lower nproc (keep mem).
  - Out of time: raise walltime, or raise njobs.

Automatic rerun. The jobs use '#PBS -r y', so PBS may restart one after a
system fault. The warning above about incomplete outputs applies then too.

Resubmitting. Wait until all previous jobs have finished (check qstat):
two sets of jobs in one directory would repeat work and rename each
other's logs. Then run the same command again.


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
