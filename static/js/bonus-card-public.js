(function () {
  "use strict";

  var installPrompt = null;

  window.addEventListener("beforeinstallprompt", function (event) {
    event.preventDefault();
    installPrompt = event;
    window.dispatchEvent(new Event("bonuscardinstallready"));
  });

  function isStandalone() {
    return Boolean(
      (window.matchMedia && window.matchMedia("(display-mode: standalone)").matches) ||
      window.navigator.standalone === true
    );
  }

  function mobileInstructions() {
    var agent = navigator.userAgent || "";
    if (/iPad|iPhone|iPod/.test(agent)) {
      return "In Safari unten auf Teilen tippen, dann 'Zum Home-Bildschirm' und anschließend 'Hinzufügen' wählen.";
    }
    if (/Android/.test(agent)) {
      return "Im Browser oben rechts das Menü öffnen und 'App installieren' oder 'Zum Startbildschirm hinzufügen' wählen.";
    }
    return "Das Browser-Menü öffnen und 'App installieren' oder 'Zum Startbildschirm hinzufügen' wählen.";
  }

  function setupSavePanel() {
    var panel = document.querySelector("[data-bonuscard-save-panel]");
    if (!panel) return;
    var button = panel.querySelector("[data-bonuscard-save-button]");
    var steps = panel.querySelector("[data-bonuscard-save-steps]");
    var status = panel.querySelector("[data-bonuscard-save-status]");
    var instruction = panel.querySelector("[data-bonuscard-save-instruction]");
    var shareButton = panel.querySelector("[data-bonuscard-share-button]");

    function showStoredState() {
      if (button) button.hidden = true;
      if (steps) steps.hidden = true;
      if (status) status.hidden = false;
    }

    function showInstructions() {
      if (instruction) instruction.textContent = mobileInstructions();
      if (steps) steps.hidden = false;
      if (status) status.hidden = true;
      if (shareButton) shareButton.hidden = typeof navigator.share !== "function";
    }

    if (isStandalone()) {
      showStoredState();
      return;
    }

    if (button) {
      button.addEventListener("click", async function () {
        if (!installPrompt) {
          showInstructions();
          return;
        }
        var currentPrompt = installPrompt;
        installPrompt = null;
        try {
          await currentPrompt.prompt();
          var choice = await currentPrompt.userChoice;
          if (choice && choice.outcome === "accepted") {
            showStoredState();
          } else {
            showInstructions();
          }
        } catch (_error) {
          showInstructions();
        }
      });
    }

    if (shareButton) {
      shareButton.addEventListener("click", async function () {
        try {
          await navigator.share({
            title: "Salon Karola Bonuscard",
            text: "Meine persönliche Salon Karola Bonuscard",
            url: window.location.href,
          });
        } catch (_error) {}
      });
    }

    window.addEventListener("appinstalled", showStoredState);
  }

  function setupCelebration() {
    var reward = document.querySelector("[data-bonuscard-celebration]");
    var stage = document.querySelector("[data-bonuscard-fireworks]");
    if (!reward || !stage || window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;

    var key = "salon-karola-bonus-celebrated:" + (reward.dataset.celebrationKey || "full");
    try {
      if (sessionStorage.getItem(key)) return;
      sessionStorage.setItem(key, "1");
    } catch (_error) {}

    var colors = ["#f6d879", "#fff7d0", "#d3a22c", "#ffffff"];
    for (var burst = 0; burst < 3; burst += 1) {
      for (var index = 0; index < 18; index += 1) {
        var spark = document.createElement("span");
        var angle = (Math.PI * 2 * index) / 18;
        var distance = 70 + (index % 5) * 13;
        spark.className = "bonuscard-firework-spark";
        spark.style.setProperty("--spark-x", Math.cos(angle) * distance + "px");
        spark.style.setProperty("--spark-y", Math.sin(angle) * distance + "px");
        spark.style.setProperty("--spark-color", colors[(index + burst) % colors.length]);
        spark.style.setProperty("--spark-delay", burst * 280 + "ms");
        spark.style.left = 24 + burst * 26 + "%";
        spark.style.top = 18 + (burst % 2) * 17 + "%";
        stage.appendChild(spark);
      }
    }
    window.setTimeout(function () { stage.replaceChildren(); }, 2600);
  }

  function registerBonuscardWorker() {
    if (!("serviceWorker" in navigator) || !window.isSecureContext) return;
    navigator.serviceWorker.register("/bonuscard/service-worker.js", { scope: "/bonuscard/", updateViaCache: "none" }).catch(function () {});
  }

  function start() {
    setupSavePanel();
    setupCelebration();
    registerBonuscardWorker();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", start, { once: true });
  } else {
    start();
  }
})();
