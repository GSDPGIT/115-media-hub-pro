export async function ensureTabData(context = {}) {
    if (context.moduleVisitState) {
        context.moduleVisitState.pro = true;
    }
    if (typeof window !== 'undefined' && window.ProSuiteUI?.loadProOverview) {
        await window.ProSuiteUI.loadProOverview();
    }
}

export async function activateTab() {
    if (typeof window !== 'undefined' && window.ProSuiteUI?.loadProOverview) {
        await window.ProSuiteUI.loadProOverview();
    }
}
