"""Selection on a train-only validation partition, before final test evaluation."""


def select_best(results):
    # Guard against an always-late classifier; require improvement over its precision.
    eligible = [r for r in results if r['tn'] > 0 and r['precision_late'] >
                (r['tp'] + r['fn']) / (r['tp'] + r['fn'] + r['tn'] + r['fp'])]
    if not eligible:
        raise ValueError('No model beats the always-late precision baseline with true negatives')
    return max(eligible, key=lambda r: (r['f1_late'], r['recall_late'], r['pr_auc'], r['model']))['model']
