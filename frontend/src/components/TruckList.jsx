import React from 'react';
import { clsx } from 'clsx';
import { Truck, AlertTriangle, CheckCircle } from 'lucide-react';
import styles from './TruckList.module.css';

const TruckCard = ({ truck, onSelect, isSelected }) => {
    const isDanger = truck.status === 'failure' || truck.risk_score > 0.7 || truck.failure_probability > 70;
    const isWarning = truck.status === 'warning' || (truck.risk_score > 0.4 && !isDanger);

    const getStatusColor = () => {
        if (isDanger) return 'var(--danger)';
        if (isWarning) return 'var(--warning)';
        return 'var(--success)';
    };

    return (
        <div
            className={clsx(styles.card, { [styles.selected]: isSelected })}
            onClick={() => onSelect(truck.truckId)}
            style={{ '--status-color': getStatusColor() }}
        >
            <div className={styles.header}>
                <div className={styles.iconWrapper}>
                    <Truck size={20} />
                </div>
                <span className={styles.truckId}>{truck.truckId}</span>
                {isDanger && <AlertTriangle size={18} className={styles.dangerIcon} />}
                {!isDanger && !isWarning && <CheckCircle size={18} className={styles.successIcon} />}
            </div>

            <div className={styles.stats}>
                <div className={styles.stat}>
                    <span className={styles.label}>RPM</span>
                    <span className={styles.value}>{truck.rpm?.toFixed(0)}</span>
                </div>
                <div className={styles.stat}>
                    <span className={styles.label}>Temp</span>
                    <span className={styles.value}>{truck.temperature?.toFixed(1)}°C</span>
                </div>
                <div className={styles.stat}>
                    <span className={styles.label}>Risk</span>
                    <span className={styles.value}>{(truck.risk_score * 100).toFixed(0)}%</span>
                </div>
            </div>

            <div className={styles.progressBar}>
                <div
                    className={styles.progressFill}
                    style={{ width: `${Math.min(truck.risk_score * 100, 100)}%` }}
                />
            </div>
        </div>
    );
};

const TruckList = ({ trucks, selectedId, onSelect }) => {
    return (
        <div className={styles.grid}>
            {trucks.map(truck => (
                <TruckCard
                    key={truck.truckId}
                    truck={truck}
                    isSelected={selectedId === truck.truckId}
                    onSelect={onSelect}
                />
            ))}
        </div>
    );
};

export default TruckList;
