import React from 'react';
import { clsx } from 'clsx';
import { ArrowUp, ArrowDown, Activity } from 'lucide-react';
import styles from './MetricCard.module.css';

const MetricCard = ({ title, value, unit, icon: Icon, trend, status = 'neutral' }) => {
    return (
        <div className={styles.card}>
            <div className={styles.header}>
                <span className={styles.title}>{title}</span>
                {Icon && <Icon className={styles.icon} size={20} />}
            </div>
            <div className={styles.content}>
                <div className={styles.valueWrapper}>
                    <span className={styles.value}>{value}</span>
                    {unit && <span className={styles.unit}>{unit}</span>}
                </div>
                {trend && (
                    <div className={clsx(styles.trend, {
                        [styles.up]: trend > 0,
                        [styles.down]: trend < 0
                    })}>
                        {trend > 0 ? <ArrowUp size={16} /> : <ArrowDown size={16} />}
                        <span>{Math.abs(trend)}%</span>
                    </div>
                )}
            </div>
        </div>
    );
};

export default MetricCard;
