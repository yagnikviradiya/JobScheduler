const STATUS = {
    PENDING: 'pending',
    RUNNING: 'running',
    SUCCEEDED: 'succeeded',
    FAILED: 'failed',
    SKIPPED: 'skipped'
}

// Main Job Scheduler Class
class JobScheduler {
    constructor(maxConcurrency = 3) {
        this.maxConcurrency = maxConcurrency;
        this.jobs = new Map();
        this.running = 0;
        this.resolveRun = null;
        this.isRunning = false;
    }

    addJob(id, deps, fn, maxRetries = 2) {
        if (this.jobs.has(id)) {
            throw new Error(`Job '${id}' already exists`);
        }

        this.jobs.set(id, {
            id,
            deps,
            fn,
            maxRetries,
            status: STATUS.PENDING,
            attempts: 0,
            error: null
        });
    }

    getStatus(id) {
        const job = this.jobs.get(id);

        if (!job) return null;

        return {
            id: job.id,
            status: job.status,
            attempts: job.attempts,
            error: job.error
        };
    }

    getAllStatus() {
        return [...this.jobs.values()].map(job => this.getStatus(job.id));
    }

    run() {
        if (this.isRunning) {
            return Promise.reject(new Error("Scheduler is already running"));
        }

        this.isRunning = true;

        return new Promise(resolve => {
            this.resolveRun = resolve;
            this._tick();
        });
    }

    _tick() {
        for (const job of this.jobs.values()) {

            if (job.status !== STATUS.PENDING) continue;

            const depStatuses = job.deps.map(dep => {
                const dependency = this.jobs.get(dep);

                if (!dependency) {
                    throw new Error(`Dependency '${dep}' not found for job '${job.id}'`);
                }

                return dependency.status;
            });

            if (depStatuses.some(status =>
                status === STATUS.FAILED || status === STATUS.SKIPPED
            )) {
                job.status = STATUS.SKIPPED;
                continue;
            }

            if (!depStatuses.every(status => status === STATUS.SUCCEEDED)) {
                continue;
            }

            if (this.running >= this.maxConcurrency) {
                continue;
            }

            this.running++;
            job.status = STATUS.RUNNING;

            this._execute(job);
        }

        const completed = [...this.jobs.values()].every(job =>
            [STATUS.SUCCEEDED, STATUS.FAILED, STATUS.SKIPPED].includes(job.status)
        );

        if (completed && this.resolveRun) {
            this.isRunning = false;

            const resolve = this.resolveRun;
            this.resolveRun = null;

            resolve(this.getAllStatus());
        }
    }

    async _execute(job) {
        while (true) {
            job.attempts++;

            try {
                await job.fn();
                job.status = STATUS.SUCCEEDED;
                break;
            } catch (err) {
                job.error = err.message;

                if (job.attempts > job.maxRetries) {
                    job.status = STATUS.FAILED;
                    break;
                }

                // Exponential Backoff
                await new Promise(resolve =>
                    setTimeout(resolve, 200 * (2 ** (job.attempts - 1)))
                );
            }
        }

        this.running--;
        this._tick();
    }
}

module.exports = { JobScheduler };