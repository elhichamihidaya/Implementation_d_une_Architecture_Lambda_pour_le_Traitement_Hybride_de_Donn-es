// ==========================================================================
// RISKLABDA - LOGIQUE APPLICATIVE COMPLETE
// ==========================================================================

// --- Données globales du système (Mocks réalistes tirés du projet) ---
const clientsDataset = [
    { id: 1, name: "Client 1", revenue: 5000, loan: 2000, score: null, risk: "Non évalué" },
    { id: 2, name: "Client 2", revenue: 2000, loan: 10000, score: null, risk: "Non évalué" },
    { id: 3, name: "Client 3", revenue: 7000, loan: 1000, score: null, risk: "Non évalué" },
    { id: 4, name: "Client 4", revenue: 3000, loan: 8000, score: null, risk: "Non évalué" },
    { id: 5, name: "Client 5", revenue: 10000, loan: 500, score: null, risk: "Non évalué" }
];

// Transactions en temps réel simulées
const transactionPool = [
    { client: "Client 1", id_client: 1, montant: 500, type: "normal" },
    { client: "Client 2", id_client: 2, montant: 20000, type: "suspicious" },
    { client: "Client 3", id_client: 3, montant: 1000, type: "normal" },
    { client: "Client 4", id_client: 4, montant: 15000, type: "suspicious" },
    { client: "Client 5", id_client: 5, montant: 800, type: "normal" },
    { client: "Client 1", id_client: 1, montant: 12000, type: "suspicious" },
    { client: "Client 3", id_client: 3, montant: 4500, type: "normal" }
];

let sparkJobExecuted = false;
let kafkaStreamActive = false;
let kafkaIntervalId = null;
let activeAlertsCount = 0;
let recentAlerts = [];
let allTransactionsLog = [];

// --- Éléments du DOM ---
const tabs = document.querySelectorAll('.nav-tab');
const tabContents = document.querySelectorAll('.tab-content');
const btnRunSpark = document.getElementById('btn-run-spark');
const sparkConsole = document.getElementById('spark-console');
const scoresTableBody = document.querySelector('#scores-table tbody');
const btnToggleKafka = document.getElementById('btn-toggle-kafka');
const kafkaConsole = document.getElementById('kafka-console');
const alertsList = document.getElementById('alerts-list');
const kpiAlerts = document.getElementById('kpi-alerts');
const kpiAlertCard = document.getElementById('kpi-alert-card');
const kpiSpeed = document.getElementById('kpi-speed');
const kpiRiskRatio = document.getElementById('kpi-risk-ratio');
const searchInput = document.getElementById('search-client-id');
const btnSearchClient = document.getElementById('btn-search-client');
const queryResultPanel = document.getElementById('query-result-panel');
const currentTimeElement = document.getElementById('current-time');

// Slides DOM
const slides = document.querySelectorAll('.slide');
const btnPrevSlide = document.getElementById('btn-prev-slide');
const btnNextSlide = document.getElementById('btn-next-slide');
const slideIndicatorsContainer = document.getElementById('slide-indicators');
const btnPrintPdf = document.getElementById('btn-print-pdf');

let currentSlideIndex = 0;

// ==========================================================================
// 1. GESTION DES ONGLETS & DATES
// ==========================================================================
tabs.forEach(tab => {
    tab.addEventListener('click', () => {
        const targetTab = tab.getAttribute('data-tab');
        
        tabs.forEach(t => t.classList.remove('active'));
        tab.classList.add('active');
        
        tabContents.forEach(content => {
            content.classList.remove('active');
            if (content.id === `${targetTab}-tab`) {
                content.classList.add('active');
            }
        });

        // Relancer l'alignement des slides si on ouvre l'onglet slides
        if (targetTab === 'slides') {
            updateSlideView();
        }
    });
});

// Mettre à jour l'heure actuelle
function updateCurrentTime() {
    const options = { year: 'numeric', month: 'long', day: 'numeric', hour: '2-digit', minute: '2-digit' };
    const dateStr = new Date().toLocaleDateString('fr-FR', options);
    if (currentTimeElement) {
        currentTimeElement.textContent = dateStr;
    }
}
updateCurrentTime();
setInterval(updateCurrentTime, 60000);

// ==========================================================================
// 2. SIMULATION COUCHE BATCH (APACHE SPARK)
// ==========================================================================
btnRunSpark.addEventListener('click', () => {
    if (sparkJobExecuted) {
        alert("Le Job Spark a déjà été exécuté. Réinitialisation pour relancement...");
        resetSparkJob();
    }
    runSparkJobSimulation();
});

function resetSparkJob() {
    sparkJobExecuted = false;
    clientsDataset.forEach(c => {
        c.score = null;
        c.risk = "Non évalué";
    });
    kpiRiskRatio.textContent = "60%";
    sparkConsole.innerHTML = '<div class="log-line text-muted">// En attente du démarrage du job Batch Spark...</div>';
    renderScoresTable();
    updateQueryResult();
}

function renderScoresTable() {
    scoresTableBody.innerHTML = '';
    clientsDataset.forEach(client => {
        const tr = document.createElement('tr');
        
        const scoreVal = client.score !== null ? client.score : '-';
        let badgeHtml = '<span class="badge text-muted">Non calculé</span>';
        
        if (client.score !== null) {
            if (client.risk === "FAIBLE") {
                badgeHtml = '<span class="badge badge-green">🟢 Risque FAIBLE</span>';
            } else {
                badgeHtml = '<span class="badge badge-red">🔴 Risque ÉLEVÉ</span>';
            }
        }

        tr.innerHTML = `
            <td><strong>C${client.id}</strong></td>
            <td>${client.revenue.toLocaleString()} €</td>
            <td>${client.loan.toLocaleString()} €</td>
            <td class="${client.score < 0 ? 'text-danger' : (client.score > 0 ? 'text-success' : '')}">${scoreVal !== '-' ? scoreVal.toLocaleString() + ' €' : '-'}</td>
            <td>${badgeHtml}</td>
        `;
        scoresTableBody.appendChild(tr);
    });
}
renderScoresTable(); // Rendu initial à vide

const sparkLogMessages = [
    { text: "[INFO] Initializing SparkSession - App: LambdaCreditBatch", type: "info" },
    { text: "[INFO] Connecting to Hadoop HDFS: hdfs://localhost:9000/data/credit/...", type: "info" },
    { text: "[INFO] Master: spark://localhost:7077 (Distributed cluster)", type: "info" },
    { text: "[SUCCESS] Master Dataset loaded: clients.csv (5 lines raw data)", type: "success" },
    { text: "[STAGE 1] Mapping fields: (id_client, revenue, loan)...", type: "normal" },
    { text: "[STAGE 2] Filtering invalid rows...", type: "normal" },
    { text: "[STAGE 3] Performing MapReduce aggregations by ID...", type: "normal" },
    { text: "[CALCUL] MapValues: score = revenue - loan", type: "warning" },
    { text: "[STAGE 4] Saving recalculated scores to Serving Layer database...", type: "normal" },
    { text: "[SUCCESS] Output stored in Parquet: /tmp/spark-output/batch-scores/", type: "success" },
    { text: "[INFO] Job Completed in 2.3 seconds. 12 tasks resolved successfully.", type: "success" }
];

function appendConsoleLog(consoleEl, text, type) {
    const div = document.createElement('div');
    div.className = `log-line ${type}`;
    div.textContent = text;
    consoleEl.appendChild(div);
    consoleEl.scrollTop = consoleEl.scrollHeight;
}

function runSparkJobSimulation() {
    btnRunSpark.disabled = true;
    sparkConsole.innerHTML = '';
    
    let stepIndex = 0;
    
    function runNextStep() {
        if (stepIndex < sparkLogMessages.length) {
            const msg = sparkLogMessages[stepIndex];
            appendConsoleLog(sparkConsole, msg.text, msg.type);
            stepIndex++;
            setTimeout(runNextStep, 350); // Pause réaliste
        } else {
            // Fin de la simulation
            sparkJobExecuted = true;
            btnRunSpark.disabled = false;
            
            // Calculer et appliquer les scores
            clientsDataset.forEach(c => {
                c.score = c.revenue - c.loan;
                c.risk = c.score < 0 ? "ÉLEVÉ" : "FAIBLE";
            });
            
            // Calculer le ratio de risque faible
            const weakRisk = clientsDataset.filter(c => c.risk === "FAIBLE").length;
            const ratio = Math.round((weakRisk / clientsDataset.length) * 100);
            kpiRiskRatio.textContent = `${ratio}%`;
            
            renderScoresTable();
            updateQueryResult();
            appendConsoleLog(sparkConsole, "=== BATCH LAYER - TERMINÉ & PERSISTÉ ===", "success");
        }
    }
    
    runNextStep();
}

// ==========================================================================
// 3. SIMULATION COUCHE SPEED (KAFKA / SPARK STREAMING)
// ==========================================================================
btnToggleKafka.addEventListener('click', () => {
    if (kafkaStreamActive) {
        stopKafkaSimulation();
    } else {
        startKafkaSimulation();
    }
});

function startKafkaSimulation() {
    kafkaStreamActive = true;
    kpiSpeed.textContent = "1.2 tx/s";
    kpiSpeed.classList.add('text-success');
    btnToggleKafka.textContent = "Arrêter le Flux Kafka";
    btnToggleKafka.classList.add('active');
    
    kafkaConsole.innerHTML = '';
    appendConsoleLog(kafkaConsole, "[KAFKA] Listening on topic 'credit-transactions'...", "info");
    appendConsoleLog(kafkaConsole, "[STREAMING] Spark Streaming listening context initialized.", "info");

    kafkaIntervalId = setInterval(generateRandomTransaction, 1500);
}

function stopKafkaSimulation() {
    kafkaStreamActive = false;
    kpiSpeed.textContent = "Inactif";
    kpiSpeed.classList.remove('text-success');
    btnToggleKafka.textContent = "Activer le Flux Kafka";
    btnToggleKafka.classList.remove('active');
    
    clearInterval(kafkaIntervalId);
    appendConsoleLog(kafkaConsole, "[INFO] Streaming context stopped.", "warning");
}

function generateRandomTransaction() {
    // Prendre une transaction de notre pool ou générer de l'aléatoire
    const randomIndex = Math.floor(Math.random() * transactionPool.length);
    const txTemplate = transactionPool[randomIndex];
    
    // Ajouter une variation de montant aléatoire pour le dynamisme
    const finalAmount = Math.round(txTemplate.montant * (0.8 + Math.random() * 0.4));
    
    const tx = {
        id_client: txTemplate.id_client,
        client: txTemplate.client,
        montant: finalAmount,
        timestamp: new Date().toLocaleTimeString('fr-FR')
    };

    allTransactionsLog.push(tx);
    
    // Message dans la console
    appendConsoleLog(kafkaConsole, `⚡ Ingested: ${tx.client} | Montant: ${tx.montant.toLocaleString()}€ | Canal: Web-API`, "normal");

    // Détection d'anomalies (> 10 000€)
    if (tx.montant > 10000) {
        triggerAlert(tx);
    }
}

function triggerAlert(tx) {
    activeAlertsCount++;
    kpiAlerts.textContent = activeAlertsCount;
    kpiAlertCard.classList.add('alert-active');
    
    const alertItem = {
        id: activeAlertsCount,
        client: tx.client,
        id_client: tx.id_client,
        montant: tx.montant,
        time: tx.timestamp,
        reason: "Montant élevé détecté (> 10 000 €)"
    };
    
    recentAlerts.unshift(alertItem);
    
    // Log spécial dans la console
    appendConsoleLog(kafkaConsole, `🚨 [ALERTE] Seuil dépassé! Client: ${tx.client} | Montant: ${tx.montant.toLocaleString()}€`, "danger");

    // Affichage dans le widget d'alertes
    renderAlertsList();
    
    // Mettre à jour l'affichage de la serving layer
    updateQueryResult();
}

function renderAlertsList() {
    if (recentAlerts.length === 0) {
        alertsList.innerHTML = '<div class="alert-empty">Aucune alerte pour l\'instant. Transactions sous surveillance.</div>';
        return;
    }

    alertsList.innerHTML = '';
    // Prendre les 4 dernières alertes
    recentAlerts.slice(0, 4).forEach(alert => {
        const div = document.createElement('div');
        div.className = 'alert-item';
        div.innerHTML = `
            <div class="alert-body">
                <span class="alert-text-main">🚨 ${alert.client} - Transaction suspecte</span>
                <span class="alert-details">Montant: ${alert.montant.toLocaleString()}€ | ${alert.reason}</span>
            </div>
            <span class="alert-time">${alert.time}</span>
        `;
        alertsList.appendChild(div);
    });
}

// ==========================================================================
// 4. COUCHE SERVING / REQUETES UNIFIEES (FUSION BATCH + STREAM)
// ==========================================================================
btnSearchClient.addEventListener('click', executeClientSearch);
searchInput.addEventListener('keypress', (e) => {
    if (e.key === 'Enter') {
        executeClientSearch();
    }
});

function executeClientSearch() {
    const searchVal = searchInput.value.trim().toLowerCase();
    if (!searchVal) {
        queryResultPanel.innerHTML = '<div class="result-placeholder text-danger">Veuillez entrer un ID de client ou un nom.</div>';
        return;
    }

    // Recherche par ID ou par nom
    const client = clientsDataset.find(c => 
        c.id.toString() === searchVal || 
        c.name.toLowerCase().includes(searchVal)
    );

    if (!client) {
        queryResultPanel.innerHTML = '<div class="result-placeholder text-danger">Client non trouvé dans le système.</div>';
        return;
    }

    // Récupérer le score calculé par batch
    const scoreVal = client.score !== null ? `${client.score.toLocaleString()} €` : "En attente d'évaluation (Job Spark non lancé)";
    let riskBadge = '<span class="badge text-muted">Non évalué</span>';
    if (client.score !== null) {
        riskBadge = client.risk === "FAIBLE" 
            ? '<span class="badge badge-green">🟢 Risque FAIBLE</span>' 
            : '<span class="badge badge-red">🔴 Risque ÉLEVÉ</span>';
    }

    // Récupérer les alertes récentes en temps réel pour ce client
    const clientAlerts = recentAlerts.filter(a => a.id_client === client.id);
    const alertBadge = clientAlerts.length > 0
        ? `<span class="badge badge-red">🚨 ${clientAlerts.length} ALERTE(S) ACTIVE(S)</span>`
        : '<span class="badge badge-green">✅ AUCUNE ALERTE</span>';

    // Récupérer les dernières transactions
    const clientTxs = allTransactionsLog.filter(t => t.id_client === client.id);
    let txHistoryHtml = '<p class="text-muted small">Aucune transaction détectée dans ce flux de session.</p>';
    if (clientTxs.length > 0) {
        txHistoryHtml = `<ul style="list-style: none; font-size: 0.8rem; padding-left: 0;">` +
            clientTxs.map(t => `<li style="margin-bottom: 0.2rem; border-bottom: 1px solid rgba(255,255,255,0.02); padding-bottom: 0.2rem;">⚡ ${t.timestamp} : <strong>${t.montant.toLocaleString()}€</strong> ${t.montant > 10000 ? '<span style="color:var(--color-danger)">[ALERTE]</span>' : ''}</li>`).join('') +
            `</ul>`;
    }

    queryResultPanel.innerHTML = `
        <div class="client-profile-card">
            <div class="profile-col">
                <h4>Informations Client</h4>
                <p class="profile-name">${client.name}</p>
                <p class="small text-muted">Revenu annuel : ${client.revenue.toLocaleString()} €</p>
                <p class="small text-muted">Prêt demandé : ${client.loan.toLocaleString()} €</p>
            </div>
            <div class="profile-col">
                <h4>Vue Batch Layer (Statique)</h4>
                <p style="margin-bottom:0.5rem;">Score global : <strong>${scoreVal}</strong></p>
                <p>Niveau de risque initial : ${riskBadge}</p>
            </div>
            <div class="profile-col">
                <h4>Vue Speed Layer (Temps Réel)</h4>
                <p style="margin-bottom:0.5rem;">Statut flux : ${alertBadge}</p>
                <p class="small text-muted">Transactions comptabilisées cette session : ${clientTxs.length}</p>
            </div>
            <div class="profile-col" style="grid-column: span 2;">
                <h4>Historique Flux de Session</h4>
                ${txHistoryHtml}
            </div>
        </div>
    `;
}

function updateQueryResult() {
    const hasSearch = searchInput.value.trim();
    if (hasSearch) {
        executeClientSearch();
    }
}


// ==========================================================================
// 5. SYSTEME DE DIAPORAMA (SLIDES INTERACTIVES)
// ==========================================================================

function initSlides() {
    slideIndicatorsContainer.innerHTML = '';
    slides.forEach((slide, index) => {
        const dot = document.createElement('div');
        dot.className = `indicator-dot ${index === 0 ? 'active' : ''}`;
        dot.addEventListener('click', () => {
            goToSlide(index);
        });
        slideIndicatorsContainer.appendChild(dot);
    });
    updateSlideView();
}

function goToSlide(index) {
    if (index < 0 || index >= slides.length) return;
    
    slides[currentSlideIndex].classList.remove('active');
    currentSlideIndex = index;
    slides[currentSlideIndex].classList.add('active');
    
    // Mettre à jour les indicateurs
    const dots = slideIndicatorsContainer.querySelectorAll('.indicator-dot');
    dots.forEach((dot, idx) => {
        if (idx === currentSlideIndex) {
            dot.classList.add('active');
        } else {
            dot.classList.remove('active');
        }
    });
}

function updateSlideView() {
    // S'assurer que le mode d'affichage est réaligné
    slides.forEach((slide, index) => {
        if (index === currentSlideIndex) {
            slide.classList.add('active');
        } else {
            slide.classList.remove('active');
        }
    });
}

btnPrevSlide.addEventListener('click', () => {
    goToSlide(currentSlideIndex - 1);
});

btnNextSlide.addEventListener('click', () => {
    goToSlide(currentSlideIndex + 1);
});

// Navigation au clavier pour les slides
document.addEventListener('keydown', (e) => {
    // Uniquement si l'onglet actif est 'slides'
    const slidesTab = document.getElementById('slides-tab');
    if (slidesTab && slidesTab.classList.contains('active')) {
        if (e.key === 'ArrowRight' || e.key === ' ') {
            goToSlide(currentSlideIndex + 1);
            e.preventDefault();
        } else if (e.key === 'ArrowLeft') {
            goToSlide(currentSlideIndex - 1);
            e.preventDefault();
        }
    }
});

// Initialiser le système
initSlides();

// ==========================================================================
// 6. EXPORT PDF POUR LINKEDIN (INSTRUCTIONS D'IMPRESSION)
// ==========================================================================
btnPrintPdf.addEventListener('click', () => {
    // Afficher des instructions d'impression claires et professionnelles
    const instructions = `
=========================================
   CONSEILS POUR L'EXPORT PDF LINKEDIN
=========================================

Pour générer un fichier PDF parfait adapté au carrousel LinkedIn :

1. Dans la fenêtre d'impression qui va s'ouvrir :
   - Destination : Choisissez "Enregistrer au format PDF".
   - Disposition : Sélectionnez "Paysage".
   - Marges : Sélectionnez "Aucune" (pour supprimer les marges blanches).
   - Options : Cochez "Graphiques d'arrière-plan" (très important pour conserver le thème sombre et les couleurs).

2. Cliquez sur Enregistrer.

Vous obtiendrez un PDF de 7 pages au format 16:9 widescreen, prêt à être glissé-déposé sur LinkedIn en tant que document de présentation !
    `;
    
    alert(instructions);
    window.print();
});
