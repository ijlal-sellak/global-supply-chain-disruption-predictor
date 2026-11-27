"""Create publication figures exclusively from exported experiment results."""
import argparse
import json
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--results', default='ml/results')
    args = parser.parse_args()
    root = Path(args.results)
    figures = root / 'figures'
    figures.mkdir(exist_ok=True)
    read = lambda name: json.loads((root / name).read_text(encoding='utf-8'))
    results, stats, curves = read('model_comparison.json'), read('data_validation.json'), read('curves.json')
    plt.rcParams.update({'font.size': 11, 'axes.spines.top': False, 'axes.spines.right': False})
    labels = {'logistic_regression': 'Régression logistique', 'random_forest': 'Random Forest', 'gbt': 'GBT'}

    def save(name):
        plt.tight_layout()
        plt.savefig(figures / name, dpi=180, bbox_inches='tight')
        plt.close()

    fig, ax = plt.subplots(figsize=(11, 5))
    x = np.arange(len(results))
    metrics = [('precision_late', 'Précision retard'), ('recall_late', 'Rappel retard'), ('f1_late', 'F1 retard'), ('roc_auc', 'ROC-AUC'), ('pr_auc', 'PR-AUC')]
    for i, (key, label) in enumerate(metrics):
        ax.bar(x + (i - 2) * .15, [r[key] for r in results], .15, label=label)
    ax.set_xticks(x, [labels[r['model']] for r in results])
    ax.set(ylim=(0, 1.12), ylabel='Score sur le test indépendant', title='Comparaison des modèles — seuil de décision 0,5')
    ax.legend(ncol=3, fontsize=9)
    save('model_comparison.png')
    for r in results:
        matrix = np.array([[r['tn'], r['fp']], [r['fn'], r['tp']]])
        fig, ax = plt.subplots(figsize=(5, 4))
        ax.imshow(matrix, cmap='Blues')
        for (i, j), value in np.ndenumerate(matrix):
            ax.text(j, i, f'{value:,}', ha='center', va='center', color='white' if value > matrix.max() / 2 else 'black', fontsize=16)
        ax.set(xticks=[0, 1], yticks=[0, 1], xticklabels=['Non-retard', 'Retard'], yticklabels=['Non-retard', 'Retard'],
               xlabel='Classe prédite', ylabel='Classe réelle', title=labels[r['model']])
        save(f"confusion_{r['model']}.png")
    for kind in ('roc', 'pr'):
        fig, ax = plt.subplots(figsize=(7, 5))
        for r in results:
            points = curves[r['model']]
            xs = [0] + [p['fpr' if kind == 'roc' else 'recall'] for p in points]
            ys = [0 if kind == 'roc' else points[0]['precision']] + [p['recall' if kind == 'roc' else 'precision'] for p in points]
            ax.plot(xs, ys, label=f"{labels[r['model']]} ({r['roc_auc' if kind == 'roc' else 'pr_auc']:.3f})")
        prevalence = int(stats['test']['classes']['1']) / stats['test']['rows']
        if kind == 'roc':
            ax.plot([0, 1], [0, 1], '--', color='gray', label='Classement aléatoire')
        else:
            ax.axhline(prevalence, ls='--', color='gray', label=f'Prévalence ({prevalence:.3f})')
        ax.set(xlabel='Taux de faux positifs' if kind == 'roc' else 'Rappel retard', ylabel='Rappel retard' if kind == 'roc' else 'Précision retard',
               title='Courbes ROC — test' if kind == 'roc' else 'Courbes précision-rappel — test', xlim=(0, 1), ylim=(0, 1.02))
        ax.legend(fontsize=9)
        save(f'{kind}_curves.png')
    fig, ax = plt.subplots(figsize=(7, 4))
    for i, (key, label) in enumerate([('0', 'Non-retard'), ('1', 'Retard')]):
        bars = ax.bar(np.arange(2) + (i - .5) * .35, [stats[s]['classes'][key] for s in ('train', 'test')], .35, label=label)
        ax.bar_label(bars, padding=3)
    ax.set(xticks=[0, 1], xticklabels=['Entraînement', 'Test'], ylabel='Nombre de commandes', title='Distribution de la cible historique DataCo')
    ax.legend()
    save('class_distribution.png')
    for name, values in read('feature_importance.json').items():
        top = sorted(values, key=lambda r: r['importance'])[-12:]
        fig, ax = plt.subplots(figsize=(11, 6))
        ax.barh([r['name'] for r in top], [r['importance'] for r in top])
        ax.set(xlabel="Importance par réduction d'impureté (non causale)", title=f'{labels[name]} — 12 composantes les plus importantes')
        save(f'importance_{name}.png')
    print(f'Generated {len(list(figures.glob("*.png")))} figures in {figures}')


if __name__ == '__main__':
    main()
