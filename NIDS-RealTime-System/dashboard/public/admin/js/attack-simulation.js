/**
 * NIDS Attack Simulation Tool JavaScript
 * Handles attack parameter configuration and execution
 */

document.addEventListener('DOMContentLoaded', () => {
    // DOM Elements
    const sourceIp = document.getElementById('source-ip');
    const sourcePort = document.getElementById('source-port');
    const destIp = document.getElementById('dest-ip');
    const destPort = document.getElementById('dest-port');
    const protocol = document.getElementById('protocol');
    const entropySlider = document.getElementById('entropy-slider');
    const entropyValue = document.getElementById('entropy-value');
    const attackType = document.getElementById('attack-type');
    const btnExecute = document.getElementById('btn-execute');
    const executionHistory = document.getElementById('execution-history');

    // Config display elements
    const configTarget = document.getElementById('config-target');
    const configAttackType = document.getElementById('config-attack-type');
    const configProtocol = document.getElementById('config-protocol');
    const configEntropyBar = document.getElementById('config-entropy-bar');

    const attackLabels = {
        ddos: 'DDoS Attack',
        bruteforce: 'Brute Force',
        portscan: 'Port Scan',
        sqlinjection: 'SQL Injection',
        mitm: 'Man-in-the-Middle',
        overflow: 'Buffer Overflow'
    };

    let executions = [];
    let isExecuting = false;

    // Update entropy slider display
    entropySlider.addEventListener('input', () => {
        entropyValue.textContent = entropySlider.value + '%';
        configEntropyBar.style.width = entropySlider.value + '%';
    });

    // Update config display on input changes
    function updateConfigDisplay() {
        configTarget.textContent = `${destIp.value}:${destPort.value}`;
        configAttackType.textContent = attackLabels[attackType.value] || attackType.value;
        configProtocol.textContent = protocol.value;
    }

    destIp.addEventListener('input', updateConfigDisplay);
    destPort.addEventListener('input', updateConfigDisplay);
    attackType.addEventListener('change', updateConfigDisplay);
    protocol.addEventListener('change', updateConfigDisplay);

    // Execute Attack
    btnExecute.addEventListener('click', async () => {
        if (isExecuting) return;
        isExecuting = true;
        btnExecute.disabled = true;
        btnExecute.innerHTML = '<i class="bi bi-arrow-repeat me-2 spin-icon"></i> Executing Attack...';

        const attackData = {
            source_ip: sourceIp.value,
            source_port: parseInt(sourcePort.value) || 8080,
            dest_ip: destIp.value,
            dest_port: parseInt(destPort.value) || 443,
            protocol: protocol.value,
            entropy: parseInt(entropySlider.value),
            attack_type: attackType.value
        };

        try {
            const response = await fetch('/api/attack-simulation', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(attackData)
            });
            
            const result = await response.json();

            const execution = {
                id: Date.now(),
                timestamp: new Date().toLocaleTimeString('vi-VN'),
                attackType: attackLabels[attackData.attack_type],
                status: result.success ? 'Success' : 'Failed'
            };

            executions.unshift(execution);
            if (executions.length > 5) executions.pop();
            updateExecutionHistory();

        } catch (err) {
            console.error('Attack execution failed:', err);
        }

        // Reset button after delay
        setTimeout(() => {
            isExecuting = false;
            btnExecute.disabled = false;
            btnExecute.innerHTML = '<i class="bi bi-exclamation-triangle me-2"></i> Execute Attack';
        }, 1500);
    });

    function updateExecutionHistory() {
        if (executions.length === 0) {
            executionHistory.innerHTML = '<p class="text-secondary text-center small py-3">No attacks executed yet</p>';
            return;
        }

        executionHistory.innerHTML = executions.map(exec => `
            <div class="execution-item mb-2">
                <div class="d-flex justify-content-between align-items-center mb-1">
                    <small class="font-monospace text-secondary">${exec.timestamp}</small>
                    <i class="bi bi-check-circle-fill text-success"></i>
                </div>
                <p class="small fw-medium text-light mb-1">${exec.attackType}</p>
                <span class="badge bg-success bg-opacity-25 text-success small">${exec.status}</span>
            </div>
        `).join('');
    }

    // Initialize
    updateConfigDisplay();
});
