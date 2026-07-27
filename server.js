const express = require("express");
const { JobScheduler } = require("./JobScheduler");

// Create server
const app = express();

// Parse JSON
app.use(express.json());

const scheduler = new JobScheduler(2); // Max concurrency = 2

function job(name, shouldFail = false) {
    return async () => {
        await new Promise(resolve => setTimeout(resolve, 4000));

        if (shouldFail) {
            throw new Error(`${name} failed`);
        }

        console.log(`${name} completed`);
    };
}

// Add Static Jobs
scheduler.addJob("A", [], job("A"));
scheduler.addJob("B", ["A"], job("B"));
scheduler.addJob("C", ["A"], job("C"));
scheduler.addJob("D", ["B", "C"], job("D")); // Multiple dependencies
scheduler.addJob("E", [], job("E", true), 2); // Permanent failure
scheduler.addJob("F", ["E"], job("F")); // Will be skipped

// Basic routes
app.post("/run", async (req, res) => {
    try {
        scheduler.run()
            .then(result => {
                console.log("Final Result:");
                console.table(result);
            })
            .catch(err => console.error(err.message));

        res.json({
            success: true,
            message: "Scheduler started"
        });

    } catch (err) {
        res.status(400).json({
            success: false,
            error: err.message
        });
    }
});

// Get All Job Status
app.get("/status", (req, res) => {
    res.json(scheduler.getAllStatus());
});

// Get Single Job Status
app.get("/status/:id", (req, res) => {
    const status = scheduler.getStatus(req.params.id);

    if (!status) {
        return res.status(404).json({
            error: "Job not found"
        });
    }

    res.json(status);
});

// Start Server
const PORT = 3000;

app.listen(PORT, () => {
    console.log(`Server running on port ${PORT}`);
});